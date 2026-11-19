use super::{Cursor, Registry};
use crate::rpc::eth::filters::Progress;
use sp_core::U256;
use std::collections::BTreeSet;
use std::sync::Arc;

const FIRST_SEED: [u64; 2] = [7, 19];
const SECOND_SEED: [u64; 2] = [8, 20];

fn first_ids() -> [u64; 8] {
    if usize::BITS == 64 {
        [
            0x3417_8D83_D12F_C33E,
            0x46D4_7ECE_7384_040F,
            0x96BB_F31E_9FF3_EFCB,
            0x71AB_59B0_9EF7_C85A,
            0x6208_5888_09D4_2FF4,
            0x2410_4A75_6EE7_58DC,
            0xF273_5BCE_B9E0_66C7,
            0x8447_ACCA_6006_19DD,
        ]
    } else {
        [
            0xD629_0FD0,
            0x7B87_3E09,
            0x19A6_EB41,
            0x1385_2859,
            0xAD4B_19DF,
            0x7FB4_D2FB,
            0x66B8_17E3,
            0x8680_5CD5,
        ]
    }
}

fn registry(tasks: &sc_service::TaskManager, seed: [u64; 2]) -> Arc<Registry> {
    Arc::new(Registry::new(Arc::new(tasks.spawn_handle()), seed))
}

fn issue(registry: &Arc<Registry>) -> U256 {
    let budget = crate::rpc::server::input().unwrap();
    let cursor = Cursor {
        filter: None,
        progress: Progress::Chain { created: 0, delivered: None, previous: None },
    };
    registry.create(None, 1, budget.charge(0).unwrap(), cursor).unwrap()
}

#[tokio::test]
async fn a_fixed_generator_issues_each_serial_once_even_after_removal() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let registry = registry(&tasks, FIRST_SEED);
    let mut issued = BTreeSet::new();
    for expected in first_ids() {
        let id = issue(&registry);
        assert_eq!(id, U256::from(expected));
        assert!(issued.insert(id));
        assert!(registry.uninstall(usize::try_from(expected).unwrap()).unwrap());
    }
}

#[tokio::test]
async fn two_endpoints_advance_independent_identifier_sequences() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let left = registry(&tasks, FIRST_SEED);
    let right = registry(&tasks, SECOND_SEED);
    let [initial, following, ..] = first_ids();
    let left_first = issue(&left);
    assert!(left.uninstall(usize::try_from(initial).unwrap()).unwrap());
    let left_next = issue(&left);
    let right_first = issue(&right);

    let expected: u64 = if usize::BITS == 64 { 0x219C_BB20_2DDA_EF2A } else { 0x871D_7982 };
    assert_eq!(left_first, U256::from(initial));
    assert_eq!(left_next, U256::from(following));
    assert_eq!(right_first, U256::from(expected));
    assert_ne!(left_first, right_first);
}
