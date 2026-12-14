//! Reads one storage value of a generated store at the head, whose blocks are the store's open
//! rows, and at a block of a closed file range, which its history files hold.

use crate::generated;

pub(crate) fn run() {
    let (_directory, store, headers) = generated::store(100);
    let hash = |number: u32| {
        let header = headers.iter().find(|header| header.number == number);
        header.unwrap().hash()
    };
    // Blocks 64..=95 are a closed file range; 96..=100 are open.
    let (head, closed) = (hash(100), hash(80));
    let key = generated::written(80).next().unwrap();
    shukuzo_test_utils::bench::bench("read at the head", 100_000, || {
        store.value(&head, &key).unwrap()
    });
    shukuzo_test_utils::bench::bench("read at a closed block", 100_000, || {
        store.value(&closed, &key).unwrap()
    });
}
