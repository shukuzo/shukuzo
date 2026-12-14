use parity_scale_codec::{Decode, Encode};
use scale_info::TypeInfo;
use sp_core::crypto::AccountId32;

#[derive(Decode, Encode, TypeInfo)]
pub(crate) enum Call {
    System(SystemCall),
    Balances(BalancesCall),
}

#[derive(Decode, Encode, TypeInfo)]
pub(crate) enum SystemCall {
    Remark { remark: Vec<u8> },
    RemarkWithEvent { remark: Vec<u8> },
}

#[derive(Decode, Encode, TypeInfo)]
pub(crate) enum BalancesCall {
    TransferAllowDeath {
        // plainstyle-allow(abbreviated-name): `TypeInfo` carries the runtime's `dest` into the measured schema.
        dest: AccountId32,
        #[codec(compact)]
        value: u128,
    },
    TransferKeepAlive {
        // plainstyle-allow(abbreviated-name): `TypeInfo` carries the runtime's `dest` into the measured schema.
        dest: AccountId32,
        #[codec(compact)]
        value: u128,
    },
}
