use parity_scale_codec::{Decode, Encode};

/// Which way a read walks its rows or blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum Direction {
    /// In ascending order.
    Forward,
    /// In descending order.
    Reverse,
}
