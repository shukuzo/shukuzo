//! Complete single-batch scalar answers through Flight's public service, beside the Arrow Flight
//! encoder over the same batches, read once. No socket is opened, and scalar rows have no storage
//! place. A range supplies the rows without growing the statement beyond its token limit.
use tonic::Request;

use crate::query::{self, Head};
use crate::small;

const ITERATIONS: u32 = 16;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Head::new(store);
    for rows in [1, 16, 256] {
        let sql = format!("SELECT value FROM range(0, {rows})");
        let served = || query::served(&owner, Request::new(query::descriptor(&sql)));
        let (schema, batches) = query::batches(&owner, &head, &sql);
        let encoded = || query::encoded(&owner, &schema, batches.clone());
        assert_eq!(served(), encoded());
        shukuzo_test_utils::bench::bench(
            &format!("answer {rows} scalar rows through Flight"),
            ITERATIONS,
            served,
        );
        shukuzo_test_utils::bench::bench(
            &format!("encode {rows} scalar rows with the Arrow Flight encoder"),
            ITERATIONS,
            encoded,
        );
    }
}
