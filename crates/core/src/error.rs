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
    let mut message = render(error);
    let mut cause = error.source();
    while let Some(layer) = cause {
        let text = render(layer);
        if !message.ends_with(&text) {
            message.push_str(": ");
            message.push_str(&text);
        }
        cause = layer.source();
    }
    message
}

fn render(error: &dyn core::error::Error) -> String {
    let mut text = String::new();
    write!(text, "{error}").expect("formatting into a String does not fail");
    text
}

#[cfg(test)]
mod tests;
