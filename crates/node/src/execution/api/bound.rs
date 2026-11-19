// The derive emits an impl beside the struct, so the expectation sits on the module that holds both.
#![expect(
    clippy::mem_forget,
    clippy::disallowed_methods,
    reason = "the Yokeable derive writes mem::forget and mem::transmute to rebind the lifetime"
)]

use sp_api::ApiRef;

use crate::execution::api::Runtime;

#[derive(yoke::Yokeable)]
pub(crate) struct Bound<'client>(ApiRef<'client, Runtime>);

impl<'client> Bound<'client> {
    pub(crate) const fn new(runtime: ApiRef<'client, Runtime>) -> Self {
        Self(runtime)
    }

    pub(crate) fn runtime(&self) -> &Runtime {
        &self.0
    }

    pub(crate) fn runtime_mut(&mut self) -> &mut Runtime {
        &mut self.0
    }
}
