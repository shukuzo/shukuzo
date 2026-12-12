use crate::error::{SqlError, external, wording};
use shukuzo_store::StoreError;

#[test]
fn a_store_refusal_reads_in_the_stores_words() {
    let refused =
        external("blocks timestamp")(SqlError::from(StoreError::MissingHistory { block: 1 }));
    assert_eq!(
        wording(&refused),
        "blocks timestamp: no history is kept at block 1; `shukuzo status` names the history this store keeps"
    );
}
