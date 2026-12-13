use std::collections::BTreeSet;
use std::sync::Arc;

use crate::rpc::eth::filters::Progress;
use crate::rpc::eth::filters::registry::Registry;

#[tokio::test]
async fn a_fixed_generator_issues_each_serial_once_even_after_removal() {
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let registry = Arc::new(Registry::new(Arc::new(tasks.spawn_handle()), [7, 19]));
    let budget = crate::rpc::server::input().unwrap();
    let ids: [u64; 8] = if usize::BITS == 64 {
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
    };
    let mut issued = BTreeSet::new();
    for expected in ids {
        let progress = Progress::Chain { created: 0, delivered: None, previous: None };
        let id = registry.create(None, 1, budget.charge(0).unwrap(), None, progress).unwrap();
        assert_eq!(id, sp_core::U256::from(expected));
        assert!(issued.insert(id));
        assert!(registry.uninstall(usize::try_from(expected).unwrap()).unwrap());
    }
}
