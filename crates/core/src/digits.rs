//! Numbers as people read them.

use core::fmt;

/// The whole `number` with a comma between each group of three digits.
pub fn grouped<Number: fmt::Display>(number: Number) -> String {
    let digits = format!("{number}");
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}
