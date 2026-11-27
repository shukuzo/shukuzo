//! The shipping allocator with counts for its Rust caller.

use shukuzo_allocator::{Allocator, GLOBAL};
use shukuzo_test_utils::allocations::Counting;

#[global_allocator]
static ALLOCATOR: Counting<Allocator> = Counting(GLOBAL);
