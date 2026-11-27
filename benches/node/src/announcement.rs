//! The SDK validator installed by the node checks announcement data alone; a header's place
//! does not change its work. Its decision is beside the same data read without the boxed future.
use core::hint::black_box;
use futures::executor::block_on;
use shukuzo_core::block::Block;
use shukuzo_test_support::history;
use shukuzo_test_utils::bench::bench;
use sp_consensus::block_validation::{
    BlockAnnounceValidator, DefaultBlockAnnounceValidator, Validation,
};

pub(crate) fn run() {
    let mut header = None;
    bench("prepare one announced header", 1, || {
        header = Some(history::header(1, Default::default(), Default::default()));
    });
    let header = header.unwrap();
    let mut validator: Box<dyn BlockAnnounceValidator<Block>> =
        Box::new(DefaultBlockAnnounceValidator);
    for data in [&[][..], &[0][..], &[0; 16][..], &[0; 256][..]] {
        let result = block_on(validator.validate(&header, data)).unwrap();
        assert_eq!(
            result,
            if data.is_empty() {
                Validation::Success { is_new_best: false }
            } else {
                Validation::Failure { disconnect: true }
            },
        );
        bench(
            &format!("validate block announcement with {} data bytes", data.len()),
            10_000,
            || {
                block_on(black_box(&mut *validator).validate(black_box(&header), black_box(data)))
                    .unwrap()
            },
        );
        bench(
            &format!("check whether {} announcement data bytes are empty", data.len()),
            10_000,
            || black_box(data).is_empty(),
        );
    }
}
