use core::ops::ControlFlow;
use std::fs::File;

use parity_scale_codec::{Decode, Encode};
use shukuzo_core::memory::Charge;
pub use shukuzo_store::frame::ReadGate;
use shukuzo_store::import;
use shukuzo_store::runtime::{Code, RecordedVersion};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_storage::ChildInfo;

use crate::boundary::{
    self, Answer, Batch, Failure, Handle, Node, StateGet, StateNode, StateOpen, StatePage,
};

/// Opens the selected code's compiled form within the call's lifetime, outside the reads gate.
pub type Forms = dyn Fn(&Code, &Charge) -> Result<File, Failure> + Send + Sync;

/// One state and the code selected at that state, including chain substitutes.
#[derive(Debug, Decode, Encode)]
pub struct Opened {
    /// The only state handle valid on this connection.
    pub handle: Handle,
    /// The header's commitment to this state.
    pub root: H256,
    /// Identity of the compiled code.
    pub hash: [u8; size_of::<H256>()],
    /// The selected runtime's version.
    pub version: RecordedVersion,
    /// Sent as a descriptor only when the worker lacks this code.
    #[codec(skip)]
    pub form: Option<File>,
}

pub(crate) fn get(node: &Node, request: StateGet, charge: &mut Charge) -> Answer<StateGet> {
    let StateGet { handle, child, key } = request;
    let block = block(node, handle)?;
    let child = child.map(ChildInfo::new_default_from_vec);
    let view = node.view();
    let trie = view.call_state(&node.head, block, charge)?;
    let mut owned = None;
    trie.read_value(child.as_ref(), &key, |value| {
        if let Some(bytes) = value {
            let mut copy = Vec::new();
            charge.reserve(&mut copy, bytes.len())?;
            copy.extend_from_slice(bytes);
            owned = Some(copy);
        }
        Ok::<(), Failure>(())
    })??;
    drop(trie);
    drop(view);
    Ok(owned)
}

pub(crate) fn page(node: &Node, request: StatePage, charge: &mut Charge) -> Answer<StatePage> {
    let StatePage { handle, child, prefix, start, bytes: limit } = request;
    let block = block(node, handle)?;
    let child = child.map(ChildInfo::new_default_from_vec);
    let view = node.view();
    let trie = view.call_state(&node.head, block, charge)?;
    let mut left = boundary::FRAME_BYTES - size_of::<u32>() - 2;
    let mut wanted =
        usize::try_from(limit).expect("a page size fits usize").min(boundary::FRAME_BYTES);
    let mut first = true;
    let mut rows = Vec::new();
    let mut output = charge.split(0);
    let mut allocation: Result<(), Failure> = Ok(());
    let complete = trie.visit_rows(child.as_ref(), &prefix, &start, charge, |key, value| {
        let bytes = Some((key, value)).encoded_size();
        let payload = key.len() + value.len();
        if !first && (bytes >= left || payload > wanted) {
            return ControlFlow::Break(());
        }
        let mut key_copy = Vec::new();
        let mut value_copy = Vec::new();
        if let Err(error) = output
            .reserve(&mut key_copy, key.len())
            .and_then(|()| output.reserve(&mut value_copy, value.len()))
            .and_then(|()| output.reserve(&mut rows, 1))
        {
            allocation = Err(Failure::from(error));
            return ControlFlow::Break(());
        }
        first = false;
        key_copy.extend_from_slice(key);
        value_copy.extend_from_slice(value);
        rows.push((key_copy, value_copy));
        left = left.saturating_sub(bytes);
        wanted = wanted.saturating_sub(payload);
        ControlFlow::Continue(())
    })?;
    drop(trie);
    drop(view);
    charge.absorb(output);
    allocation?;
    Ok((Batch(rows), complete))
}

pub(crate) fn node(node: &Node, request: StateNode, charge: &mut Charge) -> Answer<StateNode> {
    let StateNode { handle, child, hash, prefix: (bytes, odd) } = request;
    if odd.is_some_and(|byte| byte & 15 != 0) {
        return Err(Failure::Malformed);
    }
    let block = block(node, handle)?;
    let child = child.map(ChildInfo::new_default_from_vec);
    let view = node.view();
    let trie = view.call_state(&node.head, block, charge)?;
    let value = trie.read_node(child.as_ref(), &hash, &(&bytes, odd), charge)?;
    drop(trie);
    drop(view);
    Ok(value)
}

pub(crate) fn open(node: &mut Node, request: &StateOpen, charge: &mut Charge) -> Answer<StateOpen> {
    let StateOpen { block, have } = *request;
    node.state = None;
    let handle = node.handle()?;
    let mut held = charge.split(0);
    let view = node.view();
    let trie = view.call_state(&node.head, block, &mut held)?;
    let root = *trie.root();
    let selected = trie.code(CallContext::Offchain)?;
    let code = selected.code();
    let hash = code.hash();
    let form = if have == Some(hash) {
        None
    } else {
        Some(node.pass.outside(|| (node.forms)(code, charge))?)
    };
    import::check(charge)?;
    charge.grow(code.version().encoded_size())?;
    let version = RecordedVersion(code.version().clone());
    drop(selected);
    drop(trie);
    drop(held);
    drop(view);
    node.state = Some((handle, block));
    Ok(Opened { handle, root, hash, version, form })
}

fn block(node: &Node, handle: Handle) -> Result<u32, Failure> {
    let Some((id, block)) = node.state else { return Err(Failure::InvalidHandle) };
    if id != handle {
        return Err(Failure::InvalidHandle);
    }
    Ok(block)
}
