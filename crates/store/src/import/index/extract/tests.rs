use core::sync::atomic::{AtomicUsize, Ordering};
use std::io;
use std::sync::Arc;

use frame_metadata::v14::StorageEntryModifier;
use parity_scale_codec::{Compact, Encode as _};
use scale_info::{TypeDefPrimitive, TypeInfo as _};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::declaration::{Arm, Tree, Wire};
use sp_core::crypto::AccountId32;

use crate::code::declared::Resolved;
use crate::import::index::items::{Event, Ordinals};
use crate::import::index::tests::{self, Alias, Posting, RuntimeEvent, UnkeyedRuntimeEvent};
use crate::import::index::{IndexRun, Source, extract};
use crate::{ErrorKind, IndexInput, StoreError};

fn scanner(source: &Entry, runs: &[(String, IndexRun)]) -> extract::Events {
    let Some(Source::Events { storage }) = runs.first().unwrap().1.sources.get(source) else {
        panic!("an events source")
    };
    let domains = runs
        .iter()
        .enumerate()
        .map(|(at, (path, run))| (at, path.as_str(), &run.domain))
        .collect::<Vec<_>>();
    extract::Events::try_new(storage, &domains, &mut tests::admission()).unwrap()
}

fn posting(block: u32, event: Event<'_>) -> Posting {
    let mut rows = Ordinals::default();
    rows.event(block, event);
    rows.finish().pop_first().unwrap()
}

fn collect(
    scanner: &extract::Events,
    block: u32,
    value: &[u8],
    charge: &mut Charge,
    rows: &mut Vec<Posting>,
) -> Result<bool, StoreError> {
    scanner.values(block, value, &[0], &mut Ordinals::default(), charge, |_, row| {
        rows.push(posting(block, row?));
        Ok(true)
    })
}
/// The events of block 10 under the `RuntimeEvent` metadata, as one events region derives them.
struct Evented {
    path: String,
    source: Entry,
    run: IndexRun,
}

impl Evented {
    fn new() -> Self {
        let path = tests::path(AccountId32::type_info());
        let index = Entry::Index(path.clone());
        let metadata = tests::evented::<RuntimeEvent>(false, true, false);
        let source = metadata.resolution().as_ref().unwrap().event().unwrap();
        let run = tests::schema(&metadata, &index).unwrap().unwrap();
        Self { path: path.to_string(), source, run }
    }
    fn compile(&self, charge: &mut Charge) -> Result<extract::Events, StoreError> {
        let Some(Source::Events { storage }) = self.run.sources.get(&self.source) else {
            panic!("an events source")
        };
        extract::Events::try_new(storage, &[(0, self.path.as_str(), &self.run.domain)], charge)
    }
}

#[test]
fn event_variant_wrapping_no_single_variant_type_refuses_its_region() {
    let path = tests::path(AccountId32::type_info());
    let index = Entry::Index(path.clone());
    let metadata = tests::evented::<UnkeyedRuntimeEvent>(false, true, false);
    let source = metadata.resolution().as_ref().unwrap().event().unwrap();
    let declaration = tests::schema(&metadata, &index).unwrap();
    assert!(declaration.as_ref().unwrap().sources.contains_key(&source));
    let scan = scanner(&source, &[(path.to_string(), declaration.unwrap())]);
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
        if let Err(error) = collect(&scan, block, &value, &mut tests::admission(), &mut rows) {
            refusals.push(error);
        }
    }
    assert_eq!(rows, [(alice.as_slice().encode(), vec![11, 0, 0, 0])]);
    assert!(matches!(
        refusals.as_slice(),
        [StoreError::InvalidIndexInput { block: 12, input: IndexInput::Event(Some(0)), cause }]
            if matches!(cause.as_ref(), StoreError::UnsupportedEventShape)
    ));
}

#[test]
fn event_value_its_metadata_does_not_decode_refuses_its_region() {
    let region = Evented::new();
    let scan = region.compile(&mut tests::admission()).unwrap();
    let alice = [3_u8; 32];
    // `Keys(Moved(alice))` in `Finalization`, then a record whose event index no variant has.
    let value = [Compact(2_u32).encode(), vec![1, 0, 0], alice.to_vec(), vec![0, 1, 9, 0]].concat();
    let mut rows = Vec::new();
    let refusals = [collect(&scan, 10, &value, &mut tests::admission(), &mut rows).unwrap_err()];
    assert_eq!(rows, [(alice.as_slice().encode(), vec![10, 0, 0, 0])]);
    assert!(matches!(
        refusals.as_slice(),
        [StoreError::InvalidIndexInput { block: 10, input: IndexInput::Event(Some(1)), cause: _ }]
    ));
}

#[test]
fn event_scanner_compilation_refuses_refunds_and_retains_only_its_program() {
    let region = Evented::new();
    let source = &region.source;
    let run = &region.run;
    let Some(Source::Events { storage }) = run.sources.get(source) else {
        panic!("the event source is declared");
    };
    let domain = &run.domain;
    let alone = Arc::new(Budget::try_new(32 << 20).unwrap());
    let mut charge = alone.charge(0).unwrap();
    let scanner =
        extract::Events::try_new(storage, &[(0, region.path.as_str(), domain)], &mut charge)
            .unwrap();
    let program = alone.limit() - alone.remaining();
    drop((scanner, charge));

    let value = [Compact(1_u32).encode(), vec![1, 0, 0], vec![7; 32], vec![0]].concat();
    let expected = [(vec![7_u8; 32].encode(), vec![10, 0, 0, 0])];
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
    let mut charge = budget.charge(0).unwrap();
    let (compiled, heap) = crate::tests::allocated(|| region.compile(&mut charge));
    let scan = compiled.unwrap();
    assert!(
        scan.values(
            10,
            &[0],
            &[0],
            &mut Ordinals::default(),
            &mut tests::admission(),
            |_, _| panic!("an empty value has no rows")
        )
        .unwrap()
    );
    let retained = before - budget.remaining();
    assert_eq!(retained, program);
    let peak = *peak.lock();
    assert!(retained > 0);
    assert!(peak > retained, "compilation workspace precedes the finished program");
    assert!(peak >= heap, "compiler allocated {heap} bytes with only {peak} reserved");
    for _ in 0..2 {
        let mut rows = Vec::new();
        assert!(collect(&scan, 10, &value, &mut tests::admission(), &mut rows).unwrap());
        assert_eq!(rows, expected);
    }
    assert_eq!(budget.remaining(), before - retained);
    drop((scan, charge));
    assert_eq!(budget.remaining(), before);

    for limit in [1, peak - 1] {
        let refused = Arc::new(Budget::try_new(limit).unwrap());
        let mut charge = refused.charge(0).unwrap();
        let Err(error) = region.compile(&mut charge) else { panic!("compilation succeeded") };
        assert_eq!(error.kind(), ErrorKind::Exhausted);
        drop(charge);
        assert_eq!(refused.remaining(), limit);
        let mut charge = budget.charge(0).unwrap();
        let scan = region.compile(&mut charge).unwrap();
        let mut rows = Vec::new();
        assert!(collect(&scan, 10, &value, &mut tests::admission(), &mut rows).unwrap());
        assert_eq!(rows, expected);
        assert_eq!(budget.remaining(), before - retained);
        drop((scan, charge));
        assert_eq!(budget.remaining(), before);
    }
}

#[test]
fn event_scanner_checks_its_budget_before_allocating() {
    let region = Evented::new();
    let budget = Arc::new(Budget::try_new(1).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let (result, peak) = crate::tests::allocated(|| region.compile(&mut charge));
    assert!(matches!(result, Err(StoreError::InsufficientMemory)));
    assert_eq!(peak, 0);
    assert_eq!(crate::tests::calls(), 0);
    assert_eq!(budget.remaining(), 1);
}

#[test]
fn event_occurrences_preserve_output_refusals_and_stop() {
    let region = Evented::new();
    let scan = region.compile(&mut tests::admission()).unwrap();
    let mut value = Compact(3_u32).encode();
    for member in [3_u8, 5, 7] {
        value.extend([1, 0, 0]);
        value.extend([member; 32]);
        value.push(0);
    }
    let expected = [
        (vec![3_u8; 32].encode(), vec![10, 0, 0, 0]),
        (vec![5_u8; 32].encode(), vec![10, 0, 0, 4]),
        (vec![7_u8; 32].encode(), vec![10, 0, 0, 8]),
    ];
    let mut rows = Vec::new();
    assert!(collect(&scan, 10, &value, &mut tests::admission(), &mut rows).unwrap());
    assert_eq!(rows, expected);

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
    let error = scan
        .values(
            10,
            &value,
            &[0],
            &mut Ordinals::default(),
            &mut failing.charge(0).unwrap(),
            |_, _| panic!("a refused scan emits no rows"),
        )
        .unwrap_err();
    let StoreError::MemoryAdmission(cause) = error else {
        panic!("original scanner error: {error}")
    };
    assert_eq!(cause.downcast_ref::<io::Error>().unwrap().to_string(), "event walk refused");
    assert_eq!(failing.remaining(), failing.limit());

    let output_bytes = 32 + size_of::<Event<'_>>();
    for refused in 0..=1 {
        let reservations = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&reservations);
        let mut charge = Arc::new(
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
        let mut rows = Vec::new();
        let error = collect(&scan, 10, &value, &mut charge, &mut rows).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Exhausted, "{error}");
        let StoreError::MemoryAdmission(cause) = error else {
            panic!("row reservation cause: {error}")
        };
        assert_eq!(cause.to_string(), "index row refused");
        assert_eq!(reservations.load(Ordering::Relaxed), refused + 1);
        // reason: `refused` is below the three expected rows.
        assert_eq!(rows, expected.get(..refused).expect("at most three rows"));
    }
    for fail in [false, true] {
        let mut rows = Vec::new();
        let result = scan.values(
            10,
            &value,
            &[0],
            &mut Ordinals::default(),
            &mut tests::admission(),
            |_, row| {
                rows.push(posting(10, row?));
                if rows.len() == 2 {
                    if fail {
                        Err(StoreError::Write(io::Error::other("occurrence receiver refused")))
                    } else {
                        Ok(false)
                    }
                } else {
                    Ok(true)
                }
            },
        );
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
    source: Entry,
    runs: [(String, IndexRun); 2],
}

impl Paired {
    fn new() -> Self {
        let paths = [tests::path(AccountId32::type_info()), tests::path(Alias::type_info())];
        // reason: the upgraded `First` map is keyed by `Alias`, a second source of its index.
        let metadata = tests::evented::<PairedRuntimeEvent>(true, true, false);
        let source = metadata.resolution().as_ref().unwrap().event().unwrap();
        let runs = paths.map(|path| {
            let name = path.to_string();
            (name, tests::schema(&metadata, &Entry::Index(path)).unwrap().unwrap())
        });
        Self { source, runs }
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

    fn walk(
        &self,
        runs: &[(String, IndexRun)],
        value: &[u8],
        takers: &[usize],
    ) -> (Vec<Vec<Posting>>, Result<bool, StoreError>) {
        let scan = scanner(&self.source, runs);
        let mut rows = vec![Vec::new(); runs.len()];
        let result = scan.values(
            10,
            value,
            takers,
            &mut Ordinals::default(),
            &mut tests::admission(),
            |at, row| {
                rows.get_mut(at).unwrap().push(posting(10, row?));
                Ok(true)
            },
        );
        (rows, result)
    }
}

/// One walk of a block's events serves every Events index: each gets the rows its own walk
/// derives, from one program for the metadata.
#[test]
fn one_event_walk_gives_each_index_its_own_rows() {
    let paired = Paired::new();
    let value = Paired::value();
    let (rows, result) = paired.walk(&paired.runs, &value, &[0, 1]);
    assert!(result.unwrap());
    assert_eq!(rows.iter().map(Vec::len).collect::<Vec<_>>(), [2, 1]);
    for (at, own) in rows.iter().enumerate() {
        let (alone, result) = paired.walk(paired.runs.get(at..=at).unwrap(), &value, &[0]);
        assert!(result.unwrap());
        assert_eq!(alone, core::slice::from_ref(own));
    }
}

/// A failure of the shared walk refuses every index reading it at the failing record; an index
/// already refused leaves the other its rows.
#[test]
fn event_walk_failure_refuses_each_reader_and_a_refused_index_no_other() {
    let paired = Paired::new();
    // `Moved(alice)`, then a record whose event index no variant has.
    let broken = [Compact(2_u32).encode(), vec![1, 0, 0], vec![3; 32], vec![0, 1, 9, 0]].concat();
    let (rows, result) = paired.walk(&paired.runs, &broken, &[0, 1]);
    assert_eq!(rows.iter().map(Vec::len).collect::<Vec<_>>(), [1, 0]);
    assert!(matches!(
        result,
        Err(StoreError::InvalidIndexInput {
            block: 10,
            input: IndexInput::Event(Some(1)),
            cause: _
        })
    ));

    let value = Paired::value();
    let (rows, result) = paired.walk(&paired.runs, &value, &[1]);
    assert!(result.unwrap());
    let (alone, result) = paired.walk(paired.runs.get(1..).unwrap(), &value, &[0]);
    assert!(result.unwrap());
    assert_eq!(rows, [Vec::new(), alone.concat()]);
}

fn store_outer(
    kind: shukuzo_core::schema::OuterEnum,
    wire: &Wire<Tree>,
    candidates: &[(&str, &[Wire<Tree>])],
) -> shukuzo_core::decode::program::walk::Stored {
    let mut scratch = Charge::default();
    let bytes = shukuzo_core::decode::program::walk::encode(kind, wire, |site| {
        let mut aliases = Vec::new();
        for &(path, group) in candidates {
            for (slot, candidate) in group.iter().enumerate() {
                if crate::import::index::domain::same_wire(candidate, &site, &mut scratch)? {
                    aliases.push((String::from(path), u32::try_from(slot).unwrap()));
                }
            }
        }
        Ok(aliases)
    })
    .unwrap();
    shukuzo_core::decode::program::walk::Stored::read(&bytes, &mut Charge::default()).unwrap()
}

fn synthetic_events_storage(
    payload: Tree,
    candidates: &[(&str, &[Wire<Tree>])],
) -> (Entry, Resolved) {
    let prefix = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let source = Entry::Main(shukuzo_core::merkle::Key::Prefix(prefix));
    let inner = Tree::Enum(vec![Arm {
        index: 0,
        name: String::from("Happened"),
        fields: vec![(None, payload)],
    }]);
    let outer = store_outer(
        shukuzo_core::schema::OuterEnum::Event,
        &Wire {
            root: Tree::Enum(vec![Arm {
                index: 0,
                name: String::from("Pallet"),
                fields: vec![(None, inner)],
            }]),
            definitions: Vec::new(),
        },
        candidates,
    );
    let storage = crate::code::declared::Storage {
        hashers: Vec::new(),
        modifier: StorageEntryModifier::Optional,
        default: Vec::new(),
        keys: Vec::new(),
        value: Tree::List {
            length: None,
            element: Box::new(Tree::Record(vec![(Some(String::from("event")), Tree::OuterEvent)])),
        },
        docs: Vec::new(),
    };
    let resolved = crate::code::declared::reader::tests::resolved(
        Arc::new(crate::code::declared::Definition::Storage {
            prefix,
            entry: Wire { root: storage, definitions: Vec::new() },
        }),
        [None, Some(Ok(outer))],
    );
    (source, resolved)
}

fn synthetic_run(source: &Entry, storage: &Resolved, candidates: Vec<Wire<Tree>>) -> IndexRun {
    let index = crate::code::declared::reader::tests::resolved(
        Arc::new(crate::code::declared::Definition::Index(crate::code::declared::Domain {
            sources: Vec::new(),
            candidates,
        })),
        [None, None],
    );
    let domain =
        crate::import::index::domain::TypeDomain::try_new(&index, &mut Charge::default()).unwrap();
    IndexRun {
        index,
        domain,
        sources: std::collections::BTreeMap::from([(
            source.clone(),
            Source::Events { storage: storage.clone() },
        )]),
    }
}

#[test]
fn event_scanner_follows_an_upgraded_domain_under_equal_event_storage() {
    let foo = shukuzo_core::identifier::type_path("demo::Foo").unwrap();
    let u8_tree =
        Tree::Wrapper { path: foo.clone(), inner: Box::new(Tree::Primitive(TypeDefPrimitive::U8)) };
    let u16_tree = Tree::Wrapper {
        path: foo.clone(),
        inner: Box::new(Tree::Primitive(TypeDefPrimitive::U16)),
    };
    let u8_wire = Wire { root: u8_tree.clone(), definitions: Vec::new() };
    let u16_wire = Wire { root: u16_tree, definitions: Vec::new() };
    let (source, storage) =
        synthetic_events_storage(u8_tree, &[("demo::Foo", core::slice::from_ref(&u8_wire))]);
    let run_one = synthetic_run(&source, &storage, vec![u8_wire.clone()]);
    let run_two = synthetic_run(&source, &storage, vec![u8_wire, u16_wire]);
    let value = [Compact(1_u32).encode(), vec![0, 0, 7]].concat();
    let mut rows = Vec::new();
    for (block, run) in [(10, run_one), (11, run_two)] {
        let scan = scanner(&source, &[(String::from("demo::Foo"), run)]);
        assert!(collect(&scan, block, &value, &mut tests::admission(), &mut rows).unwrap());
    }
    let expected = |term: &[u8], block: u8| (term.encode(), vec![block, 0, 0, 0]);
    assert_eq!(rows, [expected(&[7], 10), expected(&[7, 0], 11)]);
}

#[test]
fn overlapping_non_equal_event_domains_both_post() {
    let u8_wire = Wire { root: Tree::Primitive(TypeDefPrimitive::U8), definitions: Vec::new() };
    let u16_wire = Wire { root: Tree::Primitive(TypeDefPrimitive::U16), definitions: Vec::new() };
    let cand_a = [u8_wire.clone(), u16_wire.clone()];
    let cand_b = [u8_wire.clone()];
    let (source, storage) = synthetic_events_storage(
        Tree::Primitive(TypeDefPrimitive::U8),
        &[("demo::A", &cand_a), ("demo::B", &cand_b)],
    );
    let run_a = synthetic_run(&source, &storage, vec![u8_wire.clone(), u16_wire]);
    let run_b = synthetic_run(&source, &storage, vec![u8_wire]);
    let scan =
        scanner(&source, &[(String::from("demo::A"), run_a), (String::from("demo::B"), run_b)]);
    let value = [Compact(1_u32).encode(), vec![0, 0, 7]].concat();
    let mut rows = [Vec::new(), Vec::new()];
    assert!(
        scan.values(
            10,
            &value,
            &[0, 1],
            &mut Ordinals::default(),
            &mut tests::admission(),
            |at, row| {
                rows.get_mut(at).unwrap().push(posting(10, row?));
                Ok(true)
            }
        )
        .unwrap()
    );
    let expected = |term: &[u8]| (term.encode(), vec![10, 0, 0, 0]);
    assert_eq!(rows[0], [expected(&[7, 0])]);
    assert_eq!(rows[1], [expected(&[7])]);
}

#[test]
fn sparse_event_reports_only_its_members() {
    let key = Tree::Wrapper {
        path: shukuzo_core::identifier::type_path("demo::Key").unwrap(),
        inner: Box::new(Tree::Primitive(TypeDefPrimitive::U16)),
    };
    let arm = |index, name: &str, tree| {
        Tree::Enum(vec![Arm { index, name: String::from(name), fields: vec![(None, tree)] }])
    };
    let call = Wire {
        root: arm(201, "Ledger", arm(42, "Pay", Tree::Compact(Box::new(key.clone())))),
        definitions: Vec::new(),
    };
    let event = Wire {
        root: arm(
            219,
            "System",
            arm(71, "Batch", Tree::List { length: None, element: Box::new(Tree::OuterCall) }),
        ),
        definitions: Vec::new(),
    };
    let prefix = [0; 32];
    let source = Entry::Main(shukuzo_core::merkle::Key::Prefix(prefix));
    let record =
        Tree::Record(vec![(None, key.clone()), (None, Tree::OuterEvent), (None, Tree::OuterCall)]);
    let storage = crate::code::declared::Storage {
        hashers: Vec::new(),
        modifier: StorageEntryModifier::Optional,
        default: Vec::new(),
        keys: Vec::new(),
        value: Tree::List { length: None, element: Box::new(record) },
        docs: Vec::new(),
    };
    let key_wire = Wire { root: key.clone(), definitions: Vec::new() };
    let candidates = [("demo::Key", core::slice::from_ref(&key_wire))];
    let call = store_outer(shukuzo_core::schema::OuterEnum::Call, &call, &candidates);
    let event = store_outer(shukuzo_core::schema::OuterEnum::Event, &event, &candidates);
    let storage = crate::code::declared::reader::tests::resolved(
        Arc::new(crate::code::declared::Definition::Storage {
            prefix,
            entry: Wire { root: storage, definitions: Vec::new() },
        }),
        [Some(Ok(call)), Some(Ok(event))],
    );
    let run = synthetic_run(&source, &storage, vec![key_wire]);
    let scan = scanner(&source, &[(String::from("demo::Key"), run)]);
    let call = |value: u16| (201_u8, 42_u8, Compact(value));
    let value = vec![(17_u16, 219_u8, 71_u8, vec![call(5), call(130)], call(29))].encode();
    let _ = scan
        .program
        .scan_members(&mut &value[1..], 1, &mut tests::admission(), |_, bytes, found| {
            assert_eq!(found.len(), 3);
            assert_eq!(found[0].descendants(), 2);
            for (index, expected) in [(1, 5_u16), (2, 130)] {
                assert_eq!(
                    found[index].plain(bytes, &mut [0; 16]).unwrap(),
                    expected.to_le_bytes()
                );
            }
            core::ops::ControlFlow::Break(())
        })
        .unwrap();
    let mut rows = Vec::new();
    assert!(collect(&scan, 10, &value, &mut tests::admission(), &mut rows).unwrap());
    assert_eq!(rows, [5_u16, 130].map(|value| (value.encode().encode(), vec![10, 219, 71, 0])));
}
