use parity_scale_codec::{Decode, Encode};

use crate::code::declared;

/// The declarations on both sides of an index encoding boundary.
#[derive(Debug, Decode, Encode)]
pub enum LookupDeclarations {
    /// The fixed account domain of signer postings.
    Account,
    /// A declared domain and the preceding key domain at a change.
    Domain {
        /// The domain in force.
        current: declared::Resolved,
        /// The preceding domain when removals can use its encoding.
        previous: Option<Box<declared::Resolved>>,
    },
}
