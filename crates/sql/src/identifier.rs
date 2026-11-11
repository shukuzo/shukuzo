/// A decimal block number as the SDK prints it: ASCII digits only, within u32.
fn block_number(text: &str) -> Option<u32> {
    (if text.bytes().all(|byte| byte.is_ascii_digit()) { Some(text.parse().ok()) } else { None })
        .flatten()
}

/// A block number or a 0x-prefixed 32-byte hash, as the SDK prints block identifiers.
pub fn block_id(text: &str) -> Option<sp_runtime::generic::BlockId<shukuzo_core::block::Block>> {
    use sp_runtime::generic::BlockId;
    match text.strip_prefix("0x") {
        Some(_) => text.parse().ok().map(BlockId::Hash),
        None => block_number(text).map(BlockId::Number),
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
