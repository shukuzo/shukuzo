//! Block and type identifiers as the command line spells them.

use sp_runtime::generic::BlockId;

/// A decimal `u32` block number in ASCII digits or a `0x`-prefixed 32-byte hash.
pub fn block_id(text: &str) -> Option<BlockId<crate::block::Block>> {
    match text.strip_prefix("0x") {
        Some(_) => text.parse().ok().map(BlockId::Hash),
        None if text.bytes().all(|byte| byte.is_ascii_digit()) => {
            text.parse().ok().map(BlockId::Number)
        }
        None => None,
    }
}

/// A complete type path as `a::b` spells it: two or more nonempty segments.
pub fn type_path(text: &str) -> Option<scale_info::Path<scale_info::form::PortableForm>> {
    if text.contains("::") && !text.split("::").any(str::is_empty) {
        Some(scale_info::Path { segments: text.split("::").map(String::from).collect() })
    } else {
        None
    }
}
