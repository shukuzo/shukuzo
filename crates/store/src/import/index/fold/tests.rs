use core::sync::atomic::{AtomicUsize, Ordering};
use std::io;
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode as _};
use scale_info::TypeInfo as _;
use shukuzo_core::memory::{Budget, MemoryError};
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;

use crate::chain::extension::Extension;
use crate::file::Row;
use crate::import::index::domain::TypeDomain;
use crate::import::index::fold::{Batch, Fold};
use crate::import::index::identity::Occurrence;
use crate::import::index::tests::{
    Alias, RuntimeEvent, UnkeyedRuntimeEvent, admission, entry, evented, extension, metadata, path,
    row, schema,
};
use crate::import::index::{Folded, METADATA_HASH_LEN, Wanted, extract};
use crate::{ErrorKind, IndexInput, StoreError};

/// The per-plan fold state outlives each source entry, so its capacity stays charged to the
/// fold across source boundaries and is charged once.
#[test]
fn folded_capacity_stays_charged_across_sources() {
    let sources = [entry("First"), entry("Second")];
    let index = Entry::Index(path(AccountId32::type_info()));
    let mut selected = schema(&metadata(false), &extension(false), &index).unwrap().unwrap();
    selected.retain(|entry, _| sources.contains(entry));
    let schemas = [(0..=6, Some(selected))];
    let wanted = [Wanted::new(&index, &schemas[..], 1..=6, Occurrence::Keys)];
    let extension = extension(false);
    let budget = Arc::new(Budget::new(16 << 20).unwrap());
    let mut fold = Fold::new(&wanted, &[], &extension, 0, budget.charge(0).unwrap(), 1).unwrap();
    let before = budget.remaining();
    for source in &sources {
        assert!(fold.begin(source).unwrap().unwrap().member());
        assert!(fold.end(&mut |_, _| Ok(true)).unwrap());
        assert!(fold.folded.capacity() > 0);
        assert_eq!(
            before - budget.remaining(),
            fold.folded.capacity() * size_of::<Folded>(),
            "after {source:?}"
        );
    }
}

/// A fold of `wanted` that emits each row as it is pushed.
fn row_by_row<'wanted>(
    wanted: &'wanted [Wanted<'wanted>],
    extension: &'wanted Extension,
) -> Fold<'wanted> {
    Fold::new(wanted, &[], extension, 0, admission(), 1).unwrap()
}

/// An emitter collecting rows and refusals.
fn collecting<'sink>(
    rows: &'sink mut Vec<Row>,
    refusals: &'sink mut Vec<StoreError>,
) -> impl FnMut(usize, Batch) -> Result<bool, StoreError> + 'sink {
    move |_, batch| {
        match batch {
            Batch::Rows { rows: emitted, charge: _ } => rows.extend(emitted),
            Batch::Refused(error) => refusals.push(error),
        }
        Ok(true)
    }
}

/// The events of block 10 under the `RuntimeEvent` metadata, as one events region derives them.
struct Evented {
    index: Entry,
    extension: Extension,
    source: Entry,
    declarations: [(core::ops::RangeInclusive<u32>, Option<crate::import::index::Sources>); 1],
}

impl Evented {
    fn new() -> Self {
        let index = Entry::Index(path(AccountId32::type_info()));
        let extension = extension(false);
        let metadata = evented::<RuntimeEvent>(false, true, false);
        let source = metadata.events().unwrap().clone();
        let declarations = [(10..=10, schema(&metadata, &extension, &index).unwrap())];
        Self { index, extension, source, declarations }
    }

    fn wanted(&self) -> [Wanted<'_>; 1] {
        [Wanted::new(&self.index, &self.declarations, 10..=10, Occurrence::Events)]
    }
}

#[test]
fn event_variant_wrapping_no_single_variant_type_refuses_its_region() {
    let index = Entry::Index(path(AccountId32::type_info()));
    let extension = extension(false);
    let metadata = evented::<UnkeyedRuntimeEvent>(false, true, false);
    let source = metadata.events().unwrap().clone();
    let declaration = schema(&metadata, &extension, &index).unwrap();
    assert!(declaration.as_ref().unwrap().contains_key(&source));
    let declarations = [(10..=12, declaration)];
    let wanted = [Wanted::new(&index, &declarations, 10..=12, Occurrence::Events)];
    let mut fold = row_by_row(&wanted, &extension);
    let alice = [3_u8; 32];
    let bob = [5_u8; 32];
    // `ApplyExtrinsic(1)` then `Keys(Moved(alice))`; `Finalization` then `Loose(bob)` at variant
    // index 9; `Initialization` then `Bare` at index 10; each with no topics.
    let keyed = [vec![0, 1, 0, 0, 0, 0, 0], alice.to_vec(), vec![0]].concat();
    let loose = [vec![1, 9], bob.to_vec(), vec![0]].concat();
    let bare = vec![2, 10, 0];
    let (mut rows, mut refusals) = (Vec::new(), Vec::new());
    for (block, value) in [
        (11, [Compact(1_u32).encode(), keyed.clone()].concat()),
        (12, [Compact(3_u32).encode(), loose, bare, keyed].concat()),
    ] {
        let mut emit = collecting(&mut rows, &mut refusals);
        assert!(fold.strict_events(&source, block, Some(value.as_slice()), &mut emit).unwrap());
    }
    assert_eq!(rows, [row(&alice, "Events", &[0, 0, 0], 11, true)]);
    assert!(matches!(
        refusals.as_slice(),
        [StoreError::InvalidIndexInput { block: 12, input: IndexInput::Event(Some(0)), cause }]
            if matches!(cause.as_ref(), StoreError::UnsupportedEventShape)
    ));
}

#[test]
fn event_value_its_metadata_does_not_decode_refuses_its_region() {
    let region = Evented::new();
    let wanted = region.wanted();
    let mut fold = row_by_row(&wanted, &region.extension);
    let alice = [3_u8; 32];
    // `Keys(Moved(alice))` in `Finalization`, then a record whose event index no variant has.
    let value = [Compact(2_u32).encode(), vec![1, 0, 0], alice.to_vec(), vec![0, 1, 9, 0]].concat();
    let (mut rows, mut refusals) = (Vec::new(), Vec::new());
    let mut emit = collecting(&mut rows, &mut refusals);
    assert!(fold.strict_events(&region.source, 10, Some(value.as_slice()), &mut emit).unwrap());
    drop(emit);
    assert_eq!(rows, [row(&alice, "Events", &[0, 0, 0], 10, true)]);
    assert!(matches!(
        refusals.as_slice(),
        [StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(1)), .. }]
    ));
}

#[test]
fn event_scanner_compilation_refuses_refunds_and_retains_only_its_program() {
    let region = Evented::new();
    let wanted = region.wanted();
    let source = &region.source;
    let Entry::Index(indexed) = &region.index else { unreachable!("an index entry") };
    let (storage, _) = region
        .declarations
        .iter()
        .find_map(|(_, sources)| sources.as_ref()?.get(source))
        .expect("the event source is declared");
    let alone = Arc::new(Budget::new(32 << 20).unwrap());
    let mut charge = alone.charge(0).unwrap();
    let mut domains = Vec::new();
    charge.reserve(&mut domains, wanted.len()).unwrap();
    let domain = TypeDomain::new(storage.types(), &region.extension, indexed, &mut charge).unwrap();
    domains.push((0, domain));
    let scanner = extract::Events::new(storage, domains, &mut charge).unwrap();
    let program = alone.limit() - alone.remaining();
    drop((scanner, charge));
    let node =
        crate::availability::tree_bytes::<([u8; METADATA_HASH_LEN], extract::Events)>(1).unwrap();

    let value = [Compact(1_u32).encode(), vec![1, 0, 0], vec![7; 32], vec![0]].concat();
    let expected = [row(&[7; 32], "Events", &[0, 0, 0], 10, true)];
    let peak = Arc::new(parking_lot::Mutex::new(0));
    let observed = Arc::clone(&peak);
    let budget = Arc::new(
        Budget::with_reservation(32 << 20, move |bytes| {
            let mut maximum = observed.lock();
            *maximum = (*maximum).max(bytes);
            Ok(())
        })
        .unwrap(),
    );
    let before = budget.remaining();
    let mut fold = row_by_row(&wanted, &region.extension);
    fold.compilation = crate::import::charge(Some(&budget), 0).unwrap();
    let (compiled, heap) = crate::tests::allocated(|| {
        fold.strict_events(source, 10, Some([0].as_slice()), &mut |_, _| {
            panic!("an empty value has no rows")
        })
    });
    assert!(compiled.unwrap());
    let retained = before - budget.remaining();
    assert_eq!(retained, program + node);
    let peak = *peak.lock();
    assert!(retained > 0);
    assert!(peak > retained, "compilation workspace precedes the finished program");
    assert!(peak >= heap, "compiler allocated {heap} bytes with only {peak} reserved");
    for _ in 0..2 {
        let (mut rows, mut refusals) = (Vec::new(), Vec::new());
        let mut emit = collecting(&mut rows, &mut refusals);
        assert!(fold.strict_events(source, 10, Some(value.as_slice()), &mut emit).unwrap());
        drop(emit);
        assert_eq!(rows, expected);
        assert!(refusals.is_empty());
    }
    assert_eq!(fold.event_scanners.len(), 1);
    assert_eq!(budget.remaining(), before - retained);
    drop(fold);
    assert_eq!(budget.remaining(), before);

    for limit in [1, peak - 1] {
        let refused = Arc::new(Budget::new(limit).unwrap());
        let mut fold = row_by_row(&wanted, &region.extension);
        fold.compilation = crate::import::charge(Some(&refused), 0).unwrap();
        let (mut rows, mut refusals) = (Vec::new(), Vec::new());
        let mut emit = collecting(&mut rows, &mut refusals);
        let error = fold.strict_events(source, 10, Some(value.as_slice()), &mut emit).unwrap_err();
        drop(emit);
        assert_eq!(error.kind(), ErrorKind::Exhausted);
        assert_eq!(rows, []);
        assert!(fold.event_scanners.is_empty());
        // A refused compilation keeps at most its map node until its charge goes.
        assert!(limit - refused.remaining() <= node);
        fold.compilation = crate::import::charge(Some(&budget), 0).unwrap();
        assert_eq!(refused.remaining(), limit);
        let mut emit = collecting(&mut rows, &mut refusals);
        assert!(fold.strict_events(source, 10, Some(value.as_slice()), &mut emit).unwrap());
        drop(emit);
        assert_eq!(rows, expected);
        assert!(refusals.is_empty());
        assert_eq!(budget.remaining(), before - retained);
        drop(fold);
        assert_eq!(budget.remaining(), before);
    }
}

#[test]
fn event_scanner_checks_its_budget_before_allocating() {
    let region = Evented::new();
    let wanted = region.wanted();
    let mut fold = row_by_row(&wanted, &region.extension);
    let budget = Arc::new(Budget::new(1).unwrap());
    fold.compilation = crate::import::charge(Some(&budget), 0).unwrap();

    let (result, peak) = crate::tests::allocated(|| {
        fold.strict_events(&region.source, 10, Some([0].as_slice()), &mut |_, _| {
            panic!("a refused compilation emits no rows")
        })
    });
    assert!(matches!(result, Err(StoreError::InsufficientMemory)));
    assert_eq!(peak, 0);
    assert_eq!(crate::tests::calls(), 0);
    assert!(fold.event_scanners.is_empty());
    assert_eq!(budget.remaining(), 1);
}

#[test]
fn event_occurrences_preserve_output_refusals_and_stop() {
    let region = Evented::new();
    let wanted = region.wanted();
    let source = &region.source;
    let mut value = Compact(3_u32).encode();
    for member in [3_u8, 5, 7] {
        value.extend([1, 0, 0]);
        value.extend([member; 32]);
        value.push(0);
    }
    let expected = [
        row(&[3; 32], "Events", &[0, 0, 0], 10, true),
        row(&[5; 32], "Events", &[0, 0, 4], 10, true),
        row(&[7; 32], "Events", &[0, 0, 8], 10, true),
    ];
    let (mut rows, mut refusals) = (Vec::new(), Vec::new());
    let mut emit = collecting(&mut rows, &mut refusals);
    let mut fold = row_by_row(&wanted, &region.extension);
    assert!(fold.strict_events(source, 10, Some(value.as_slice()), &mut emit).unwrap());
    drop(emit);
    assert_eq!(rows, expected);
    assert!(refusals.is_empty());

    let observed = Arc::new(AtomicUsize::new(0));
    let used = Arc::clone(&observed);
    let failing = Arc::new(
        Budget::with_reservation(32 << 20, move |bytes| {
            let previous = used.load(Ordering::Relaxed);
            if bytes.checked_sub(previous) == Some(3) {
                return Err(MemoryError::Reservation(Box::new(io::Error::other(
                    "event walk refused",
                ))));
            }
            used.store(bytes, Ordering::Relaxed);
            Ok(())
        })
        .unwrap(),
    );
    let mut fold = row_by_row(&wanted, &region.extension);
    fold.current = failing.charge(0).unwrap();
    let error = fold
        .strict_events(source, 10, Some(value.as_slice()), &mut |_, _| {
            panic!("a refused scan emits no rows")
        })
        .unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("original scanner error: {error}")
    };
    assert_eq!(cause.downcast_ref::<io::Error>().unwrap().to_string(), "event walk refused");
    drop(fold);
    assert_eq!(failing.remaining(), failing.limit());

    // reason: three rows are expected.
    let output_bytes = expected.first().expect("a first row").bytes() + 3 * size_of::<Row>();
    for refused in 0..=1 {
        let reservations = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&reservations);
        let charge = Arc::new(
            Budget::with_reservation(32 << 20, {
                let previous = AtomicUsize::new(0);
                move |bytes| {
                    let used = previous.load(Ordering::Relaxed);
                    if bytes.checked_sub(used) == Some(output_bytes)
                        && counted.fetch_add(1, Ordering::Relaxed) == refused
                    {
                        return Err(MemoryError::Reservation(Box::new(io::Error::other(
                            "index row refused",
                        ))));
                    }
                    previous.store(bytes, Ordering::Relaxed);
                    Ok(())
                }
            })
            .unwrap(),
        )
        .charge(0)
        .unwrap();
        let mut fold = row_by_row(&wanted, &region.extension);
        fold.current = charge;
        let (mut rows, mut refusals) = (Vec::new(), Vec::new());
        let mut emit = collecting(&mut rows, &mut refusals);
        let error = fold.strict_events(source, 10, Some(value.as_slice()), &mut emit).unwrap_err();
        drop(emit);
        assert_eq!(error.kind(), ErrorKind::Exhausted, "{error}");
        let StoreError::MemoryAdmission(cause) = error else {
            panic!("row reservation cause: {error}")
        };
        assert_eq!(cause.to_string(), "index row refused");
        assert_eq!(reservations.load(Ordering::Relaxed), refused + 1);
        // reason: `refused` is below the three expected rows.
        assert_eq!(rows, expected.get(..refused).expect("at most three rows"));
        assert!(refusals.is_empty());
    }
    for fail in [false, true] {
        let mut rows = Vec::new();
        let mut fold = row_by_row(&wanted, &region.extension);
        let result = fold.strict_events(source, 10, Some(value.as_slice()), &mut |_, batch| {
            let Batch::Rows { rows: emitted, charge: _ } = batch else {
                panic!("the value decodes")
            };
            rows.extend(emitted);
            if rows.len() == 2 {
                if fail {
                    Err(StoreError::Write(io::Error::other("occurrence receiver refused")))
                } else {
                    Ok(false)
                }
            } else {
                Ok(true)
            }
        });
        if fail {
            let error = result.unwrap_err();
            let StoreError::Write(cause) = error else { panic!("the receiver's error: {error}") };
            assert_eq!(cause.to_string(), "occurrence receiver refused");
        } else {
            assert!(!result.unwrap());
        }
        // reason: three rows are expected.
        assert_eq!(rows, expected.get(..2).expect("three rows"));
    }
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum PairedEvent {
    Moved(AccountId32),
    Met(Alias),
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum PairedRuntimeEvent {
    Keys(PairedEvent),
}

/// The events of block 10 under the `PairedRuntimeEvent` metadata, as the events regions of an
/// `AccountId32` index and an `Alias` index derive them.
struct Paired {
    indices: [Entry; 2],
    extension: Extension,
    source: Entry,
    declarations: [[(core::ops::RangeInclusive<u32>, Option<crate::import::index::Sources>); 1]; 2],
}

impl Paired {
    fn new() -> Self {
        let indices =
            [Entry::Index(path(AccountId32::type_info())), Entry::Index(path(Alias::type_info()))];
        let extension = extension(false);
        // reason: the upgraded `First` map is keyed by `Alias`, a second source of its index.
        let metadata = evented::<PairedRuntimeEvent>(true, true, false);
        let source = metadata.events().unwrap().clone();
        let declarations = indices
            .each_ref()
            .map(|index| [(10..=10, schema(&metadata, &extension, index).unwrap())]);
        Self { indices, extension, source, declarations }
    }

    fn wanted(&self) -> Vec<Wanted<'_>> {
        // reason: each index has its declarations.
        self.indices
            .iter()
            .zip(&self.declarations)
            .map(|(index, declared)| Wanted::new(index, declared, 10..=10, Occurrence::Events))
            .collect()
    }

    /// `Moved(alice)`, `Met(alias)` and `Moved(bob)` in `Finalization`, each with no topics.
    fn value() -> Vec<u8> {
        [
            Compact(3_u32).encode(),
            vec![1, 0, 0],
            vec![3; 32],
            vec![0],
            vec![1, 0, 1],
            vec![9; 32],
            vec![0],
            vec![1, 0, 0],
            vec![5; 32],
            vec![0],
        ]
        .concat()
    }

    /// The rows and refusals of each of `wanted` from one fold of `value` after `prepare`, and
    /// the event programs it compiled.
    fn walk(
        &self,
        wanted: &[Wanted<'_>],
        value: &[u8],
        prepare: impl FnOnce(&mut Fold<'_>),
    ) -> (Vec<Vec<Row>>, Vec<(usize, StoreError)>, usize) {
        let mut fold = row_by_row(wanted, &self.extension);
        prepare(&mut fold);
        let mut rows = vec![Vec::new(); wanted.len()];
        let mut refusals = Vec::new();
        let walked = fold.strict_events(&self.source, 10, Some(value), &mut |at, batch| {
            match batch {
                // reason: the fold emits only for its wanted regions.
                Batch::Rows { rows: emitted, charge: _ } => {
                    rows.get_mut(at).expect("a wanted region").extend(emitted);
                }
                Batch::Refused(error) => refusals.push((at, error)),
            }
            Ok(true)
        });
        assert!(walked.unwrap());
        (rows, refusals, fold.event_scanners.len())
    }
}

/// One walk of a block's events serves every Events index: each gets the rows its own walk
/// derives, from one program for the metadata.
#[test]
fn one_event_walk_gives_each_index_its_own_rows() {
    let paired = Paired::new();
    let wanted = paired.wanted();
    let value = Paired::value();
    let (rows, refusals, programs) = paired.walk(&wanted, &value, |_| {});
    assert!(refusals.is_empty());
    assert_eq!(programs, 1);
    assert_eq!(rows.iter().map(Vec::len).collect::<Vec<_>>(), [2, 1]);
    for (at, own) in rows.iter().enumerate() {
        let (alone, refused, _) = paired.walk(wanted.get(at..=at).unwrap(), &value, |_| {});
        assert!(refused.is_empty());
        assert_eq!(alone, core::slice::from_ref(own));
    }
}

/// A failure of the shared walk refuses every index reading it at the failing record; an index
/// already refused leaves the other its rows.
#[test]
fn event_walk_failure_refuses_each_reader_and_a_refused_index_no_other() {
    let paired = Paired::new();
    let wanted = paired.wanted();
    // `Moved(alice)`, then a record whose event index no variant has.
    let broken = [Compact(2_u32).encode(), vec![1, 0, 0], vec![3; 32], vec![0, 1, 9, 0]].concat();
    let (rows, refusals, _) = paired.walk(&wanted, &broken, |_| {});
    assert_eq!(rows.iter().map(Vec::len).collect::<Vec<_>>(), [1, 0]);
    assert!(matches!(
        refusals.as_slice(),
        [
            (0, StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(1)), .. }),
            (1, StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(1)), .. }),
        ]
    ));

    let value = Paired::value();
    let (rows, refusals, _) = paired.walk(&wanted, &value, |fold| {
        // reason: the pair has two outputs.
        fold.outputs.get_mut(0).expect("the first output").refused = true;
    });
    let (alone, _, _) = paired.walk(wanted.get(1..).unwrap(), &value, |_| {});
    assert!(refusals.is_empty());
    assert_eq!(rows, [Vec::new(), alone.concat()]);
}
