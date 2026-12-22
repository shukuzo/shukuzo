//! One form of the metadata of the runtimes that requests used last.

use core::hash::BuildHasherDefault;
use std::hash::DefaultHasher;
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_core::memory::Budget;
use shukuzo_store::cache::{Resident, SharedPool};
use sp_core::H256;

/// Runtimes whose metadata is made at one time.
const MAKERS: usize = 16;

/// A form of the metadata and what it weighs.
pub(crate) struct Form<T: ?Sized> {
    pub value: Arc<T>,
    pub bytes: usize,
}

impl<T: ?Sized> Clone for Form<T> {
    fn clone(&self) -> Self {
        Self { value: Arc::clone(&self.value), bytes: self.bytes }
    }
}

impl<T: ?Sized> Resident for Form<T> {
    fn bytes(&self) -> usize {
        self.bytes
    }
}

/// Keeps the form by the hash of the runtime's code.
pub(crate) struct Metadata<T: ?Sized> {
    kept: SharedPool<H256, Form<T>, BuildHasherDefault<DefaultHasher>>,
    /// Held while a form is made, so that concurrent callers of one runtime make it once.
    making: [Mutex<()>; MAKERS],
}

impl<T: ?Sized> Metadata<T> {
    pub(crate) fn within(memory: &Arc<Budget>, bytes: usize) -> Self {
        let bytes = u64::try_from(bytes).expect("usize fits inside u64");
        Self {
            kept: SharedPool::within(memory, bytes, 1, None, BuildHasherDefault::new()),
            making: core::array::from_fn(|_| Mutex::new(())),
        }
    }

    pub(crate) fn get(&self, code: &H256) -> Option<Arc<T>> {
        self.kept.lookup(0, code).map(|form| form.value)
    }

    pub(crate) fn shared<E, F: FnOnce() -> Result<Form<T>, E>>(
        &self,
        code: &H256,
        make: F,
    ) -> Result<Arc<T>, E> {
        if let Some(value) = self.get(code) {
            return Ok(value);
        }
        let maker = usize::from(code.0[0]) % MAKERS;
        let _making_guard = self.making.get(maker).expect("a remainder of MAKERS").lock();
        if let Some(value) = self.get(code) {
            return Ok(value);
        }
        let form = make()?;
        self.kept.replace(0, code, &form);
        Ok(form.value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FORM: usize = 1 << 20;

    #[test]
    fn a_form_displaces_the_least_used_and_only_when_it_fits() {
        let memory = Arc::new(Budget::try_new(4 * FORM).unwrap());
        let metadata = Metadata::<u8>::within(&memory, 3 * FORM);
        let code = |byte| H256::repeat_byte(byte);
        let make = |byte, bytes| {
            let form = || Ok::<_, ()>(Form { value: Arc::new(byte), bytes });
            assert_eq!(*metadata.shared(&code(byte), form).unwrap(), byte);
        };
        let kept = || [1, 2, 3].map(|byte| metadata.get(&code(byte)).is_some());
        make(1, FORM);
        make(2, FORM);
        assert!(metadata.get(&code(1)).is_some());
        make(3, FORM);
        assert_eq!(kept(), [true, false, true]);

        make(4, 4 * FORM);
        assert_eq!(kept(), [true, false, true], "a form beyond the cache displaces nothing");

        let _request = memory.charge(memory.remaining()).unwrap();
        make(5, 5 * FORM / 2);
        assert_eq!(kept(), [true, false, true], "a full budget wipes nothing");
        make(6, FORM);
        assert!(metadata.get(&code(6)).is_some(), "the room of the least used serves the new");
        assert_eq!(memory.remaining(), 0);
    }
}
