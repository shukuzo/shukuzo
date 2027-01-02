//! Statements and backslash commands at the SQL prompt.

use shukuzo_core::block::Block;
use shukuzo_node::cli;
use shukuzo_sql::sqlparser::dialect::GenericDialect;
use shukuzo_sql::sqlparser::tokenizer::{Location, Token, Tokenizer, TokenizerError};
use sp_runtime::generic::BlockId;

/// The commands available at the SQL prompt.
pub(crate) const COMMANDS: &str =
    "\\help, \\tables [PATTERN], \\schema NAME, \\at BLOCK, \\head, \\quit";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Statement<'input> {
    Ready { text: &'input str, rest: &'input str },
    Incomplete(Option<TokenizerError>),
    Malformed(TokenizerError),
}

enum Scan<'input> {
    Found(Statement<'input>),
    Again(&'input str),
}

pub(crate) fn statement(mut input: &str) -> Statement<'_> {
    // Bound: each rescan consumes comments or whitespace before a command.
    loop {
        match scan(input) {
            Scan::Found(found) => return found,
            Scan::Again(rest) => input = rest,
        }
    }
}

fn is_incomplete(error: &TokenizerError) -> bool {
    error.message.starts_with("Unterminated ")
        || error.message.starts_with("Unexpected EOF ")
        || error.message.ends_with(" before EOF.")
}

fn split(input: &str, at: usize) -> (&str, &str) {
    input.split_at_checked(at).expect("every offset given here is a character boundary")
}

#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
fn scan(input: &str) -> Scan<'_> {
    let input = input.trim_ascii_start();
    if input.starts_with('\\') {
        let end = input.find('\n').unwrap_or(input.len());
        let (text, rest) = split(input, end);
        return Scan::Found(Statement::Ready { text, rest });
    }
    let mut tokens = Vec::new();
    let tokenized =
        Tokenizer::new(&GenericDialect, input).tokenize_with_location_into_buf(&mut tokens);
    let mut content = false;
    for token in tokens {
        let end = match token.token {
            Token::SemiColon => byte(input, token.span.end),
            Token::Backslash => {
                let Some((text, rest)) = backslash(input, byte(input, token.span.start)) else {
                    content = true;
                    continue;
                };
                return if content {
                    Scan::Found(Statement::Ready { text, rest })
                } else {
                    Scan::Again(rest)
                };
            }
            Token::Whitespace(_) => continue,
            // reason: the remaining native tokens contribute SQL text, not statement boundaries.
            _ => {
                content = true;
                continue;
            }
        };
        let (head, rest) = split(input, end);
        return Scan::Found(Statement::Ready { text: if content { head } else { "" }, rest });
    }
    if let Err(error) = tokenized {
        return Scan::Found(if is_incomplete(&error) {
            Statement::Incomplete(Some(error))
        } else {
            Statement::Malformed(error)
        });
    }
    Scan::Found(if !content {
        Statement::Ready { text: "", rest: "" }
    } else {
        Statement::Incomplete(None)
    })
}

fn backslash(input: &str, begin: usize) -> Option<(&str, &str)> {
    let (before, after) = split(input, begin);
    #[expect(
        clippy::disallowed_methods,
        reason = "the input's first line begins at the input's start, after no newline"
    )]
    let line = before.rsplit_once('\n').map_or(before, |(_, line)| line);
    if !line.trim_ascii().is_empty() {
        return None;
    }
    Some((before, after))
}

#[expect(
    clippy::disallowed_methods,
    reason = "sqlparser's span end is one column past a line's last character"
)]
fn byte(input: &str, location: Location) -> usize {
    // reason: sqlparser numbers token lines and columns from one.
    let lines = usize::try_from(location.line).expect("a line number fits in usize") - 1;
    let begin = input.split_inclusive('\n').take(lines).map(str::len).sum::<usize>();
    let columns = usize::try_from(location.column).expect("a column number fits in usize") - 1;
    split(input, begin)
        .1
        .char_indices()
        .nth(columns)
        .map_or(input.len(), |(offset, _)| begin + offset)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Command<'input> {
    Help,
    Tables(Option<&'input str>),
    Schema(&'input str),
    At(BlockId<Block>),
    Head,
    Quit,
}

#[derive(Debug)]
pub(crate) enum ParseError {
    Block(cli::ArgumentError),
    Command,
}

impl<'input> Command<'input> {
    pub(crate) fn parse(input: &'input str) -> Result<Self, ParseError> {
        let input = input.trim_ascii();
        let (command, rest) =
            input.split_once(|symbol: char| symbol.is_ascii_whitespace()).unwrap_or((input, ""));
        let argument = match rest.trim_ascii() {
            "" => None,
            value => Some(value),
        };
        match (command, argument) {
            ("\\help", None) => Ok(Self::Help),
            ("\\tables", pattern) => Ok(Self::Tables(pattern)),
            ("\\schema", Some(name)) => Ok(Self::Schema(name)),
            ("\\at", Some(block)) => cli::block(block).map(Self::At).map_err(ParseError::Block),
            ("\\head", None) => Ok(Self::Head),
            ("\\quit", None) => Ok(Self::Quit),
            _ => Err(ParseError::Command),
        }
    }
}

#[cfg(test)]
mod tests;
