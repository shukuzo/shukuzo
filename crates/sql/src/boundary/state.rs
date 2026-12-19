use core::num::NonZeroUsize;
use core::ops::ControlFlow;
use std::fs::File;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode, Output};
use parking_lot::Mutex;
use rustix::fs::{self, OFlags};
use shukuzo_core::memory::Charge;
use shukuzo_store::runtime::{Code, RecordedVersion};
use shukuzo_store::{BlockTrie, import};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_storage::ChildInfo;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::boundary::{
    self, Answer, Failure, Handle, Node, Sink, StateGet, StateNode, StateOpen, StatePage, Streamed,
    sink,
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

/// The node shares this gate across all statement publications.
#[derive(Debug, Clone)]
pub struct ReadGate(Arc<Semaphore>);

impl ReadGate {
    /// One read pass at a time per serving core.
    pub fn new(cores: NonZeroUsize) -> Self {
        Self(Arc::new(Semaphore::new(cores.get())))
    }

    pub(crate) fn enter(&self) -> OwnedSemaphorePermit {
        futures::executor::block_on(Arc::clone(&self.0).acquire_owned())
            .expect("the reads gate never closes")
    }
}

/// Shared by the frame writer and the budget's pass check on the serving thread.
#[derive(Default)]
pub(crate) struct Pass(Mutex<Option<OwnedSemaphorePermit>>);

impl Pass {
    pub(crate) fn begin(&self, gate: &ReadGate) {
        *self.0.lock() = Some(gate.enter());
    }

    pub(crate) fn end(&self) {
        *self.0.lock() = None;
    }

    pub(crate) fn outside<T, F: FnOnce() -> T>(&self, work: F) -> T {
        let Some(permit) = self.0.lock().take() else { return work() };
        let gate = ReadGate(Arc::clone(permit.semaphore()));
        drop(permit);
        let result = work();
        self.begin(&gate);
        result
    }
}

impl<Dest: Output> Node<Dest> {
    pub(crate) fn state_get(&self, request: StateGet, _charge: &Charge) -> Streamed<StateGet> {
        let StateGet { handle, child, key } = request;
        let child = child.map(ChildInfo::new_default_from_vec);
        self.state(handle)?
            .read_value(child.as_ref(), &key, |value| {
                sink::single::<StateGet, _, _>(&value, &mut *self.output.lock())
            })
            .map_err(Failure::from)
    }

    pub(crate) fn state_page(
        &self,
        request: StatePage,
        charge: &mut Charge,
    ) -> Streamed<StatePage> {
        let StatePage { handle, child, prefix, start, bytes: limit } = request;
        let child = child.map(ChildInfo::new_default_from_vec);
        let output = &mut *self.output.lock();
        let mut sink = Sink::<StatePage, _>::new(output);
        let mut left = boundary::FRAME_BYTES - size_of::<u32>() - 2;
        let mut wanted =
            usize::try_from(limit).expect("a page size fits usize").min(boundary::FRAME_BYTES);
        let mut first = true;
        let complete = self.state(handle)?.visit_rows(
            child.as_ref(),
            &prefix,
            &start,
            charge,
            |key, value| {
                let bytes = Some((key, value)).encoded_size();
                let payload = key.len() + value.len();
                if !first && (bytes >= left || payload > wanted) {
                    return ControlFlow::Break(());
                }
                first = false;
                sink.row((key, value));
                left = left.saturating_sub(bytes);
                wanted = wanted.saturating_sub(payload);
                ControlFlow::Continue(())
            },
        )?;
        Ok(sink.finish(&complete))
    }

    pub(crate) fn state_node(&self, request: StateNode, charge: &mut Charge) -> Answer<StateNode> {
        let StateNode { handle, child, hash, prefix: (bytes, odd) } = request;
        if odd.is_some_and(|byte| byte & 15 != 0) {
            return Err(Failure::Malformed);
        }
        let child = child.map(ChildInfo::new_default_from_vec);
        Ok(self.state(handle)?.read_node(child.as_ref(), &hash, &(&bytes, odd), charge)?)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "the generated dispatch moves each decoded request into its handler"
    )]
    pub(crate) fn state_open(
        &mut self,
        request: StateOpen,
        charge: &mut Charge,
    ) -> Answer<StateOpen>
    where
        Dest: Send + 'static,
    {
        let StateOpen { block, have } = request;
        self.state = None;
        let handle = self.handle()?;
        let mut held = self.budget.charge(size_of::<BlockTrie>())?;
        let trie = self.view.call_state(&self.head, block, &mut held)?;
        let root = *trie.root();
        let selected = trie.code(CallContext::Offchain)?;
        let code = selected.code();
        let hash = code.hash();
        let form = if have == Some(hash) {
            None
        } else {
            let file = self.pass.outside(|| (self.forms)(code, charge))?;
            if fs::fcntl_getfl(&file)?.intersects(OFlags::WRONLY | OFlags::RDWR) {
                return Err(Failure::Status {
                    code: i32::from(tonic::Code::Internal),
                    message: String::from("compiled form is writable"),
                });
            }
            Some(file)
        };
        import::check(charge)?;
        charge.grow(code.version().encoded_size())?;
        let version = RecordedVersion(code.version().clone());
        self.state = Some((handle, Box::new(trie), held));
        Ok(Opened { handle, root, hash, version, form })
    }

    fn state(&self, handle: Handle) -> Result<&BlockTrie, Failure> {
        let Some((id, trie, _)) = &self.state else { return Err(Failure::InvalidHandle) };
        if *id != handle {
            return Err(Failure::InvalidHandle);
        }
        Ok(trie)
    }
}
