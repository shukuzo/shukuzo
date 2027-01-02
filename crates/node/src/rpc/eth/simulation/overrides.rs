use core::cmp::Reverse;
use core::fmt;
use std::sync::Arc;

use frame_decode::storage::{StorageHasher, StorageInfo, StorageInfoError, StorageTypeInfo as _};
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_value::{Composite, Primitive, Value, ValueDef};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::frame::FrameError;
use sp_core::{H160, H256, U256};
use sp_state_machine::Backend as _;

use crate::boundary::BoundaryError;
use crate::rpc::RpcError;
use crate::rpc::eth::EthError;
use crate::rpc::eth::runtime::{self, Execution};
use crate::rpc::eth::wire::Bytes;

const PREFIX_BYTES: usize = 48 + H160::len_bytes();
const SLOT_BYTES: usize = 16 + H256::len_bytes();
const STORAGE_KEY_BYTES: usize = PREFIX_BYTES + SLOT_BYTES;
/// Encoded size of one valid EVM storage key in a `StatePageReply` (`Compact(116) + 116 + None`).
const WIRE_KEY_BYTES: usize = 2 + STORAGE_KEY_BYTES + 1;
/// Worst-case heap bytes per buffered `StatePageReply` entry, including vector growth.
const PAGE_ENTRY_BYTES: usize = 3 * size_of::<(Vec<u8>, Option<Vec<u8>>)>() + STORAGE_KEY_BYTES;
const NODE_SLOTS: usize = 12;
const MINIMUM_NODE_ENTRIES: usize = 5;

#[cfg(test)]
mod tests;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Account {
    nonce: Option<U256>,
    balance: Option<U256>,
    code: Option<Bytes>,
    state: Option<Entries<H256, H256>>,
    state_diff: Option<Entries<H256, H256>>,
}

/// Decode maps to bounded vectors, keeping the last value for each key and visiting in key order.
struct Entries<K, V>(Vec<(K, usize, V)>);

impl<'de, K: Deserialize<'de> + Copy + Ord, V: Deserialize<'de>> Deserialize<'de>
    for Entries<K, V>
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(EntriesVisitor(core::marker::PhantomData))
    }
}

struct EntriesVisitor<K, V>(core::marker::PhantomData<(K, V)>);

impl<'de, K: Deserialize<'de> + Copy + Ord, V: Deserialize<'de>> Visitor<'de>
    for EntriesVisitor<K, V>
{
    type Value = Entries<K, V>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an Ethereum override object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut entries = Vec::new();
        // Bound: Each pass consumes one entry of the input object.
        while let Some((key, value)) = map.next_entry()? {
            entries.push((key, entries.len(), value));
        }
        entries.sort_unstable_by_key(|(key, position, _)| (*key, Reverse(*position)));
        entries.dedup_by_key(|(key, _, _)| *key);
        Ok(Entries(entries))
    }
}

pub(crate) struct Accounts {
    entries: Entries<H160, Account>,
    charge: Charge,
}

// Four copies cover string scratch, code normalization and decoded code. The remaining
// sixteen cover four vector slots per entry, including the old allocation during growth.
// An account needs at least 46 input bytes. A state field adds at least ten for its prefix.
// Each slot's 134 bytes pay for both its vector entry and the retained overlay row.
const ENTRY_FACTOR: usize = 16;
const _: () = assert!(
    4 * size_of::<(H160, usize, Account)>() <= ENTRY_FACTOR * 46
        && PREFIX_BYTES <= ENTRY_FACTOR * 10,
    "the shortest account funds the vector and a state field funds its storage prefix",
);

impl Accounts {
    pub(crate) async fn decode_async(
        raw: &RawValue,
        input: &Arc<Budget>,
    ) -> Result<Self, RpcError> {
        let decoded = raw.get().len().saturating_mul(4 + ENTRY_FACTOR);
        let charge = input.charge_async(decoded).await.map_err(EthError::OverrideMemory)?;
        Self::decode_charged(raw, charge)
    }

    pub(crate) fn apply(self, state: &mut Execution<'_>) -> Result<(), RpcError> {
        let Self { entries, mut charge } = self;
        if entries.0.is_empty() {
            return Ok(());
        }
        // One sparse root and the SDK's temporary key clone while inserting outside a transaction.
        charge
            .grow(overlay_node_bytes(state.changes().changes()) + STORAGE_KEY_BYTES)
            .map_err(EthError::OverrideMemory)?;
        let mut result = Ok(());
        for (address, _, entry) in entries.0 {
            result = state
                .check_awaited()
                .and_then(|()| apply_account(state, &mut charge, &address, entry));
            if result.is_err() {
                break;
            }
        }
        state.retain_override_input(charge);
        result
    }

    fn decode_charged(raw: &RawValue, charge: Charge) -> Result<Self, RpcError> {
        let entries = serde_json::from_str(raw.get())
            .map_err(|source| crate::rpc::eth::invalid_params(format!("{source}")))?;
        Ok(Self { entries, charge })
    }
}

/// Charge the complete retained storage entries before handing them to the overlay.
fn admit(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    writes: usize,
    bytes: usize,
) -> Result<(), RpcError> {
    let bytes =
        writes.saturating_mul(overlay_row_bytes(state.changes().changes())).saturating_add(bytes);
    charge.grow(bytes).map_err(EthError::OverrideMemory)?;
    Ok(())
}

fn overlay_node_bytes<'entry, K: 'entry, V: 'entry, I: Iterator<Item = (&'entry K, &'entry V)>>(
    _: I,
) -> usize {
    // An internal node has 11 entries, 12 edges, and a header that fits one entry.
    NODE_SLOTS * (size_of::<K>() + size_of::<V>() + size_of::<usize>())
}

fn overlay_row_bytes<'entry, K: 'entry, V: 'entry, I: Iterator<Item = (&'entry K, &'entry V)>>(
    entries: I,
) -> usize {
    // Every non-root node holds at least five entries.
    overlay_node_bytes(entries).div_ceil(MINIMUM_NODE_ENTRIES)
}

pub(crate) fn map_key(pallet: &[u8], name: &[u8], key: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(48 + key.len());
    result.extend(sp_core::hashing::twox_128(pallet));
    result.extend(sp_core::hashing::twox_128(name));
    append_key(&mut result, key);
    result
}

pub(crate) fn append_key(result: &mut Vec<u8>, key: &[u8]) {
    result.extend(sp_core::hashing::blake2_128(key));
    result.extend_from_slice(key);
}

fn stored(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    key: &[u8],
) -> Result<Option<Vec<u8>>, RpcError> {
    let (base, changes, _) = state.override_state();
    if let Some(value) = changes.storage(key) {
        let Some(value) = value else { return Ok(None) };
        charge.grow(value.len()).map_err(EthError::OverrideMemory)?;
        return Ok(Some(Vec::from(value)));
    }
    base.storage(key).map_err(runtime::error)
}

fn apply_account(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    address: &H160,
    entry: Account,
) -> Result<(), RpcError> {
    if entry.balance.is_some() || entry.nonce.is_some() {
        account(state, charge, address, entry.balance.as_ref(), entry.nonce.as_ref())?;
    }
    if let Some(code) = entry.code {
        let code = code.into_vec();
        admit(state, charge, 2, (2 * PREFIX_BYTES + 5).saturating_add(code.len()))?;
        state
            .changes()
            .set_storage(map_key(b"EVM", b"AccountCodesMetadata", address.as_bytes()), None);
        state
            .changes()
            .set_storage(map_key(b"EVM", b"AccountCodes", address.as_bytes()), Some(code.encode()));
    }
    if entry.state.is_none() && entry.state_diff.is_none() {
        return Ok(());
    }
    let prefix = map_key(b"EVM", b"AccountStorages", address.as_bytes());
    if entry.state.is_some() {
        clear_storage(state, charge, &prefix)?;
    }
    for (slot, _, value) in
        entry.state.into_iter().chain(entry.state_diff).flat_map(|slots| slots.0)
    {
        state.check_awaited()?;
        let mut key = Vec::with_capacity(STORAGE_KEY_BYTES);
        key.extend_from_slice(&prefix);
        append_key(&mut key, slot.as_bytes());
        state.changes().set_storage(key, Some(Vec::from(value.as_bytes())));
    }
    Ok(())
}

fn clear_storage(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    prefix: &[u8],
) -> Result<(), RpcError> {
    if state
        .changes()
        .changes()
        .any(|(key, _)| key.starts_with(prefix) && key.len() != STORAGE_KEY_BYTES)
    {
        return Err(RpcError::from(EthError::Internal("invalid EVM account storage key")));
    }
    let _ = state.changes().clear_prefix(prefix);
    shukuzo_executor::mark_began();
    let (base, changes, response) = state.override_state();
    let tombstone = overlay_row_bytes(changes.changes()) + STORAGE_KEY_BYTES;
    let per_key = WIRE_KEY_BYTES + PAGE_ENTRY_BYTES;
    let mut cursor: Option<Vec<u8>> = None;
    let mut cleared: usize = 0;
    // Bound: each page advances `cursor` strictly past its last key until `has_more` is false.
    loop {
        if shukuzo_executor::is_stopped() || response.is_some_and(|response| !response.is_awaited())
        {
            return Err(RpcError::Busy);
        }
        let count = (cleared / 2).clamp(1, crate::boundary::PAGE);
        let page_charge = count.saturating_mul(per_key);
        charge.grow(page_charge).map_err(EthError::OverrideMemory)?;
        let max_bytes = u32::try_from(count.saturating_mul(WIRE_KEY_BYTES)).unwrap_or(u32::MAX);
        let mut page_guard = charge.split(page_charge);
        let page = base
            .key_page(prefix, cursor.as_deref(), max_bytes)
            .map_err(|error| runtime::error(error.into_blockchain_error()))?;
        let next_cursor = if page.has_more {
            let Some((last_key, _)) = page.entries.last() else {
                return Err(runtime::error(
                    BoundaryError::Frame(FrameError::Malformed).into_blockchain_error(),
                ));
            };
            Some(last_key.clone())
        } else {
            None
        };
        let vec_bytes =
            page.entries.capacity().saturating_mul(size_of::<(Vec<u8>, Option<Vec<u8>>)>());
        let keys_bytes: usize = page.entries.iter().map(|(key, _)| key.capacity()).sum();
        page_guard
            .resize(vec_bytes.saturating_add(keys_bytes))
            .map_err(EthError::OverrideMemory)?;
        for (key, _) in page.entries {
            if shukuzo_executor::is_stopped()
                || response.is_some_and(|response| !response.is_awaited())
            {
                return Err(RpcError::Busy);
            }
            let key_bytes = key.capacity();
            if key.len() != STORAGE_KEY_BYTES || key_bytes > STORAGE_KEY_BYTES {
                return Err(RpcError::from(EthError::Internal("invalid EVM account storage key")));
            }
            charge.absorb(page_guard.split(key_bytes));
            charge.grow(tombstone.saturating_sub(key_bytes)).map_err(EthError::OverrideMemory)?;
            changes.set_storage(key, None);
            cleared += 1;
        }
        drop(page_guard);
        let Some(next) = next_cursor else { return Ok(()) };
        cursor = Some(next);
    }
}

fn account_basic(state: &mut Execution<'_>, address: &H160) -> Result<(U256, U256), RpcError> {
    state.execute("EthereumRuntimeRPCApi_account_basic", address.as_bytes())
}

fn storage<'metadata>(
    runtime: &'metadata RuntimeMetadata,
    pallet: &str,
    item: &str,
) -> Result<Option<StorageInfo<'metadata, u32>>, RpcError> {
    let found = match runtime {
        RuntimeMetadata::V14(metadata) => metadata.storage_info(pallet, item),
        RuntimeMetadata::V15(metadata) => metadata.storage_info(pallet, item),
        RuntimeMetadata::V16(metadata) => metadata.storage_info(pallet, item),
        RuntimeMetadata::V0(_)
        | RuntimeMetadata::V1(_)
        | RuntimeMetadata::V2(_)
        | RuntimeMetadata::V3(_)
        | RuntimeMetadata::V4(_)
        | RuntimeMetadata::V5(_)
        | RuntimeMetadata::V6(_)
        | RuntimeMetadata::V7(_)
        | RuntimeMetadata::V8(_)
        | RuntimeMetadata::V9(_)
        | RuntimeMetadata::V10(_)
        | RuntimeMetadata::V11(_)
        | RuntimeMetadata::V12(_)
        | RuntimeMetadata::V13(_) => {
            return Err(runtime::error(
                "account override is unavailable for this historical metadata",
            ));
        }
    };
    match found {
        Ok(info) => Ok(Some(info)),
        Err(
            StorageInfoError::PalletNotFound { pallet_name: _ }
            | StorageInfoError::StorageNotFound { name: _, pallet_name: _ },
        ) => Ok(None),
        Err(cause) => Err(runtime::error(cause)),
    }
}

fn update<Registry: scale_value::scale::TypeResolver<TypeId = u32>>(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    registry: &Registry,
    info: &StorageInfo<'_, u32>,
    owner: &[u8],
    path: &[&str],
    number: u128,
) -> Result<(), RpcError> {
    let Some(default) = info.default_value.as_deref() else {
        return Err(runtime::error("missing System.Account default"));
    };
    // A Finney System.Account write retains its complete encoded row, with one key.
    admit(state, charge, 1, 48 + owner.len() + default.len())?;
    let key = map_key(b"System", b"Account", owner);
    let raw = stored(state, charge, &key)?;
    let mut input = raw.as_deref().unwrap_or(default);
    let mut value = scale_value::scale::decode_as_type(&mut input, info.value_id, registry)
        .map_err(runtime::error)?;
    if !input.is_empty() {
        return Err(runtime::error("trailing data in Finney System.Account"));
    }
    replace(&mut value, path, number)?;
    let mut bytes = Vec::new();
    scale_value::scale::encode_as_type(&value, info.value_id, registry, &mut bytes)
        .map_err(runtime::error)?;
    state.changes().set_storage(key, Some(bytes));
    Ok(())
}

// The balance probe dirties one key. Its first table has four buckets and 16 trailing
// control bytes. It cannot resize for the single host write.
const FIRST_DIRTY_BUCKETS: usize = 4;
const CONTROL_TAIL: usize = 16;

const WEI_PER_RAO: u64 = 1_000_000_000;
/// Finney credentials bind an alias's funds to its registered owner. Its Ethereum nonce stays
/// at the legacy backing account and may survive reaping in EVM.AccountNonces.
fn account(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    address: &H160,
    balance: Option<&U256>,
    nonce: Option<&U256>,
) -> Result<(), RpcError> {
    let (original_balance, original_nonce) = account_basic(state, address)?;
    let legacy = backing_account(address);
    let metadata = state.metadata()?;
    let runtime = &metadata.1;
    let Some(info) = storage(runtime, "System", "Account")? else {
        return Err(runtime::error("missing System.Account metadata"));
    };
    if !account_map(&info) {
        return Err(runtime::error("account override requires the Finney System.Account mapping"));
    }
    let Some(registry) = shukuzo_core::schema::registry(runtime) else {
        return Err(runtime::error("runtime type registry unavailable"));
    };
    if let Some(target) = nonce
        && *target != original_nonce
    {
        let native_nonce = u32::try_from(*target).map_err(runtime::error)?;
        update(state, charge, registry, &info, &legacy, &["nonce"], u128::from(native_nonce))?;
        if let Some(saved) = storage(runtime, "EVM", "AccountNonces")? {
            if !account_map(&saved) {
                return Err(runtime::error("unrecognized EVM nonce storage"));
            }
            admit(state, charge, 1, 48 + legacy.len() + size_of::<u32>())?;
            state.changes().set_storage(
                map_key(b"EVM", b"AccountNonces", &legacy),
                Some(native_nonce.encode()),
            );
        }
    }
    if let Some(target) = balance
        && *target != original_balance
    {
        let owner = balance_owner(state, charge, address, &legacy, runtime)?;
        // Ask the selected runtime for its actual spendable ceiling, which includes frozen
        // funds and the existential deposit. Preserve every unrelated account field.
        let free = &["data", "free"];
        let (ceiling, _) = {
            let probe_bytes =
                FIRST_DIRTY_BUCKETS * (size_of::<Vec<u8>>() + 1) + CONTROL_TAIL + 48 + owner.len();
            charge.grow(probe_bytes).map_err(EthError::OverrideMemory)?;
            let _probe_guard = charge.split(probe_bytes);
            state.discard(|state| {
                update(state, charge, registry, &info, &owner, free, u128::from(u64::MAX))?;
                account_basic(state, address)
            })?
        };
        let Some(delta) = ceiling.checked_sub(*target) else {
            return Err(runtime::error("balance override exceeds Finney's spendable balance"));
        };
        let unit = U256::from(WEI_PER_RAO);
        if !(delta % unit).is_zero() {
            return Err(runtime::error("balance override is not representable in rao"));
        }
        let Some(native) =
            u64::MAX.checked_sub(u64::try_from(delta / unit).map_err(runtime::error)?)
        else {
            return Err(runtime::error("balance override overflows"));
        };
        update(state, charge, registry, &info, &owner, free, u128::from(native))?;
    }
    let actual = account_basic(state, address)?;
    if actual
        != (balance.copied().unwrap_or(original_balance), nonce.copied().unwrap_or(original_nonce))
    {
        return Err(runtime::error("this runtime cannot represent the requested account override"));
    }
    Ok(())
}

const ADDRESS_PREIMAGE: usize = 4 + H160::len_bytes();
fn backing_account(address: &H160) -> [u8; H256::len_bytes()] {
    let mut preimage = [0; ADDRESS_PREIMAGE];
    let [first, second, third, colon, tail @ ..] = &mut preimage;
    [*first, *second, *third, *colon] = *b"evm:";
    *tail = address.0;
    sp_core::hashing::blake2_256(&preimage)
}

fn account_map(info: &StorageInfo<'_, u32>) -> bool {
    matches!(info.keys.as_ref(), [key] if key.hasher == StorageHasher::Blake2_128Concat)
}

fn balance_owner(
    state: &mut Execution<'_>,
    charge: &mut Charge,
    address: &H160,
    legacy: &[u8; H256::len_bytes()],
    runtime: &RuntimeMetadata,
) -> Result<[u8; H256::len_bytes()], RpcError> {
    let Some(aliases) = storage(runtime, "HashedAccounts", "EvmAliases")? else {
        return Ok(*legacy);
    };
    if !account_map(&aliases) {
        return Err(runtime::error("unrecognized Finney EVM alias storage"));
    }
    admit(state, charge, 0, 48 + H160::len_bytes())?;
    let key = map_key(b"HashedAccounts", b"EvmAliases", address.as_bytes());
    match stored(state, charge, &key)? {
        Some(raw) => {
            <[u8; H256::len_bytes()]>::decode_all(&mut raw.as_slice()).map_err(runtime::error)
        }
        None => Ok(*legacy),
    }
}

fn replace(value: &mut Value<u32>, path: &[&str], number: u128) -> Result<(), RpcError> {
    let mut field = value;
    for name in path {
        let ValueDef::Composite(Composite::Named(members)) = &mut field.value else {
            return Err(runtime::error("unrecognized Finney account layout"));
        };
        let Some((_, member)) = members.iter_mut().find(|(key, _)| key == name) else {
            return Err(runtime::error("missing Finney account field"));
        };
        field = member;
    }
    unsigned(field, number)
}

fn unsigned(mut field: &mut Value<u32>, number: u128) -> Result<(), RpcError> {
    // Bound: Each descent strips one wrapper until a primitive or an invalid shape.
    loop {
        match &mut field.value {
            ValueDef::Primitive(Primitive::U128(value)) => {
                *value = number;
                return Ok(());
            }
            ValueDef::Composite(Composite::Unnamed(fields)) => {
                let [inner] = fields.as_mut_slice() else {
                    return Err(runtime::error("unrecognized Finney account denomination"));
                };
                field = inner;
            }
            ValueDef::Composite(Composite::Named(_))
            | ValueDef::Variant(_)
            | ValueDef::BitSequence(_)
            | ValueDef::Primitive(
                Primitive::Bool(_)
                | Primitive::Char(_)
                | Primitive::String(_)
                | Primitive::I128(_)
                | Primitive::U256(_)
                | Primitive::I256(_),
            ) => {
                return Err(runtime::error("Finney account field is not an unsigned amount"));
            }
        }
    }
}
