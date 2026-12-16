use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeSet;
use std::sync::Arc;

use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;

#[test]
fn declared_schema_maps_refuse_and_release_query_admission() {
    let directory = shukuzo_test_utils::directory::scratch();
    let _store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let limit = Arc::new(AtomicUsize::new(usize::MAX));
    let current = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let budget = Arc::new(
        Budget::with_reservation(1 << 20, {
            let limit = Arc::clone(&limit);
            let current = Arc::clone(&current);
            let peak = Arc::clone(&peak);
            move |bytes| {
                if bytes > limit.load(Ordering::Relaxed) {
                    return Err(shukuzo_core::memory::MemoryError::Exhausted);
                }
                current.store(bytes, Ordering::Relaxed);
                let _ = peak.fetch_max(bytes, Ordering::Relaxed);
                Ok(())
            }
        })
        .unwrap(),
    );
    let index =
        Entry::Index(scale_info::Path { segments: vec!["admission".to_owned(), "Key".to_owned()] });
    let selected = BTreeSet::from([index.clone()]);
    let capture = || -> Result<_, crate::StoreError> {
        let mut charge = crate::import::charge(Some(&budget), 0)?;
        let mut bodies = Vec::new();
        let mut indices = crate::close::changes::Indices::new();
        let _ = crate::close::changes::slot(&mut indices, &index, &mut charge)?;
        for range in [1..=2, 3..=4] {
            crate::close::changes::record_run(
                &(1..=4),
                range,
                None,
                Some(&selected),
                &mut bodies,
                &mut indices,
                &mut charge,
                Some(&budget),
            )?;
        }
        Ok((bodies, indices, charge))
    };
    let (bodies, indices, charge) = capture().unwrap();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0].blocks, 1..=2);
    assert_eq!(bodies[1].blocks, 3..=4);
    assert!(bodies.iter().all(|run| run.signer.is_none()));
    assert_eq!(indices[&index].len(), 2);
    assert!(indices[&index].iter().all(|(_, sources)| sources.is_none()));
    let retained = charge.bytes();
    let maximum = peak.load(Ordering::Relaxed);
    assert!(retained > 0);
    assert_eq!(current.load(Ordering::Relaxed), retained);
    assert_eq!(budget.remaining(), budget.limit() - retained);
    drop((bodies, indices, charge));
    assert_eq!(current.load(Ordering::Relaxed), 0);
    assert_eq!(budget.remaining(), budget.limit());
    for maximum in [1, retained / 2, maximum - 1] {
        limit.store(maximum, Ordering::Relaxed);
        assert_eq!(capture().err().unwrap().kind(), crate::ErrorKind::Exhausted);
        assert_eq!(current.load(Ordering::Relaxed), 0);
        assert_eq!(budget.remaining(), budget.limit());
    }
    limit.store(usize::MAX, Ordering::Relaxed);
    drop(capture().unwrap());
    assert_eq!(current.load(Ordering::Relaxed), 0);
    assert_eq!(budget.remaining(), budget.limit());
}
