use parity_scale_codec::Encode as _;
use shukuzo_core::block::{Block, Header};

pub(crate) fn main() -> Result<(), shukuzo_core::scale::ScaleError> {
    let block = Block {
        header: Header {
            number: 1,
            parent_hash: Default::default(),
            state_root: Default::default(),
            extrinsics_root: Default::default(),
            digest: Default::default(),
        },
        extrinsics: Vec::new(),
    };
    let mut bytes = block.encode();
    assert_eq!(shukuzo_core::scale::decode_all::<Block>(&bytes)?, block);
    bytes.push(0);
    assert_eq!(
        shukuzo_core::scale::decode_all::<Block>(&bytes),
        Err(shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 })
    );
    Ok(())
}
