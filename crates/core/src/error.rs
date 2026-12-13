//! Classifies failures and renders their cause chains.

use core::fmt::Write as _;

/// The classes callers act on differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Input violates its declared format, shape or commitment.
    Source,
    /// A bound or capacity refused the input.
    Exhausted,
}

/// Renders an error and its causes once each. Shukuzo layers display only themselves; upstream
/// layers such as `DataFusion` and `sp_blockchain` also display their cause, which is then not
/// repeated.
pub fn report(error: &(dyn core::error::Error + 'static)) -> String {
    joined(core::iter::successors(Some(error), |&layer| layer.source()).map(render))
}

const SEPARATOR: &str = ": ";
/// Joins the layers outermost first, omitting a cause already shown as a complete layer.
pub fn joined<Layers: Iterator<Item = String>>(layers: Layers) -> String {
    let mut message = String::new();
    for text in layers {
        if let Some(prefix) = message.strip_suffix(&text)
            && (prefix.is_empty() || prefix.ends_with(SEPARATOR))
        {
            continue;
        }
        if !message.is_empty() {
            message.push_str(SEPARATOR);
        }
        message.push_str(&text);
    }
    message
}

fn render(error: &(dyn core::error::Error + 'static)) -> String {
    let mut text = String::new();
    write!(text, "{error}").expect("formatting into a String does not fail");
    text
}

#[cfg(test)]
mod tests;
