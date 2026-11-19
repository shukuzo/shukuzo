//! A request's envelope read in one pass over its bytes: it accepts exactly the bodies
//! `serde_json` 1.0.145, with the workspace's `arbitrary_precision` and `raw_value` features,
//! deserializes into jsonrpsee's `Request` fields
//! (`jsonrpc` "2.0", `id`, `method`, optional raw `params`; unknown fields ignored, a repeated
//! field refused, the fields also as a four-element array), with the same id, method and params.
//! The differential test below compares it with that derived struct over generated bodies.

use jsonrpsee::types::Id;
use std::borrow::Cow;

/// A request's fields: its id, its method and its raw params, borrowed from the body unless a
/// string's escapes had to be decoded.
pub(crate) struct Envelope<'body> {
    pub id: Id<'body>,
    pub method: Cow<'body, str>,
    pub params: Option<&'body str>,
}

/// Whether a call opens a subscription or is answered once.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallKind {
    /// The call is answered once.
    Plain,
    /// The call opens a subscription.
    Subscription,
}

/// An array or an object, as a skipped value opens one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Container {
    Array,
    Object,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Call,
    Notification,
    Invalid,
}

pub(crate) fn notification(body: &[u8]) -> bool {
    Envelope::read(body, Kind::Notification).is_some()
}

pub(crate) fn invalid(body: &[u8]) -> Option<Id<'_>> {
    Envelope::read(body, Kind::Invalid).map(|envelope| envelope.id)
}

/// Validate the whole array before any callback runs, then borrow entries without collecting
/// references or retaining `serde_json`'s byte-per-level raw-value scratch. `skip` keeps one bit
/// per level, so even adversarial nesting stays within the input's completion credit.
pub(crate) fn batch(body: &[u8]) -> Option<impl Iterator<Item = &[u8]> + Clone> {
    if core::str::from_utf8(body).is_err() {
        return None;
    }
    let mut reader = Reader { bytes: body, at: 0 };
    if reader.whitespace()? != b'[' {
        return None;
    }
    let mut at = reader.at + 1;
    reader.skip()?;
    let closing = reader.at - 1;
    if reader.whitespace().is_some() {
        return None;
    }
    Some(core::iter::from_fn(move || {
        let mut cursor = Reader { bytes: body, at };
        if cursor.whitespace().is_none() || cursor.at >= closing {
            return None;
        }
        let start = cursor.at;
        cursor.skip().expect("a validated array entry");
        let end = cursor.at;
        let comma = cursor.whitespace() == Some(b',');
        at = cursor.at + usize::from(comma);
        Some(body.get(start..end).expect("a validated array entry lies within the body"))
    }))
}

impl<'body> Envelope<'body> {
    /// SDK-retained fields and temporary escaped subscription-ID decoding. The method is
    /// dropped after lookup, before retaining either receipt.
    pub(crate) fn owned_bytes(&self, kind: CallKind) -> (usize, usize) {
        let copies = super::input::SDK_ID_COPIES;
        let (id, decoded) = match (&self.id, kind) {
            (Id::Str(Cow::Borrowed(text)), CallKind::Plain) => (text.len(), 0),
            (Id::Str(Cow::Owned(text)), CallKind::Plain) => (text.capacity(), 0),
            (Id::Str(Cow::Borrowed(text)), CallKind::Subscription) => (copies * text.len(), 0),
            (Id::Str(Cow::Owned(text)), CallKind::Subscription) => {
                (copies * text.len(), text.capacity())
            }
            (Id::Null | Id::Number(_), _) => (0, 0),
        };
        let params = match self.params {
            Some(params) => params.len(),
            None => 0,
        };
        (id + params, decoded)
    }

    /// The envelope of `body`, `None` where serde refuses it.
    pub(crate) fn parse(body: &'body [u8]) -> Option<Self> {
        Self::read(body, Kind::Call)
    }

    fn read(body: &'body [u8], kind: Kind) -> Option<Self> {
        let mut reader = Reader { bytes: body, at: 0 };
        let envelope = match reader.whitespace()? {
            b'{' => {
                reader.at += 1;
                reader.object(kind)?
            }
            b'[' => {
                reader.at += 1;
                reader.sequence(kind)?
            }
            _ => return None,
        };
        if reader.whitespace().is_none() { Some(envelope) } else { None }
    }
}

/// A position in a body.
struct Reader<'body> {
    bytes: &'body [u8],
    at: usize,
}

/// A `params` field as read: `null`, or the raw bytes of its value.
enum Params<'body> {
    Null,
    Raw(&'body str),
}

impl<'body> Params<'body> {
    /// The raw value, `None` for `null`.
    fn raw(self) -> Option<&'body str> {
        match self {
            Self::Null => None,
            Self::Raw(raw) => Some(raw),
        }
    }
}

/// A string escape: a byte, or a UTF-16 unit of `\u`.
enum Escape {
    Byte(u8),
    Unit(u16),
}

impl<'body> Reader<'body> {
    /// Skips JSON whitespace; the byte after it, `None` at the end.
    fn whitespace(&mut self) -> Option<u8> {
        while let Some(b' ' | b'\n' | b'\t' | b'\r') = self.bytes.get(self.at) {
            self.at += 1;
        }
        self.bytes.get(self.at).copied()
    }

    /// Takes `byte` after whitespace.
    fn eat(&mut self, byte: u8) -> Option<()> {
        if self.whitespace()? == byte {
            let _: () = self.at += 1;
            Some(())
        } else {
            None
        }
    }

    /// Takes `word` exactly.
    fn literal(&mut self, word: &[u8]) -> Option<()> {
        let rest = self.bytes.get(self.at..).expect("the position lies within the body");
        if rest.starts_with(word) {
            let _: () = self.at += word.len();
            Some(())
        } else {
            None
        }
    }

    /// The fields of an object whose `{` is taken, as the derived visitor's `visit_map` reads
    /// them with `serde_json`'s `MapAccess`.
    fn object(&mut self, kind: Kind) -> Option<Envelope<'body>> {
        let mut version = false;
        let mut id = None;
        let mut method = None;
        let mut params = None;
        let mut first = true;
        loop {
            let mut next = self.whitespace()?;
            if next == b'}' {
                self.at += 1;
                break;
            }
            if !first {
                if next != b',' {
                    return None;
                }
                self.at += 1;
                next = self.whitespace()?;
            }
            first = false;
            if next != b'"' {
                return None;
            }
            self.at += 1;
            let key = self.string()?;
            self.eat(b':')?;
            let unread = match kind {
                Kind::Invalid => key != "id",
                Kind::Notification => key == "id",
                Kind::Call => false,
            };
            if unread {
                self.skip()?;
                continue;
            }
            match &*key {
                "jsonrpc" if !version => {
                    self.version()?;
                    version = true;
                }
                "id" if id.is_none() => id = Some(self.id()?),
                "method" if method.is_none() => method = Some(self.text()?),
                "params" if params.is_none() => params = Some(self.params()?),
                "jsonrpc" | "id" | "method" | "params" => return None,
                _ => self.skip()?,
            }
        }
        if kind != Kind::Invalid {
            (if version { Some(()) } else { None })?;
        }
        Some(Envelope {
            id: if kind == Kind::Notification { Id::Null } else { id? },
            method: if kind == Kind::Invalid { Cow::Borrowed("") } else { method? },
            params: params.and_then(Params::raw),
        })
    }

    /// The four fields in order in an array whose `[` is taken, as the derived visitor's
    /// `visit_seq` reads them with `serde_json`'s `SeqAccess` and `end_seq` closes them.
    fn sequence(&mut self, kind: Kind) -> Option<Envelope<'body>> {
        self.first_element()?;
        if kind == Kind::Invalid {
            let id = self.id()?;
            self.eat(b']')?;
            return Some(Envelope { id, method: Cow::Borrowed(""), params: None });
        }
        self.version()?;
        self.next_element()?;
        let id = if kind == Kind::Call {
            let id = self.id()?;
            self.next_element()?;
            id
        } else {
            Id::Null
        };
        let method = self.text()?;
        self.next_element()?;
        let params = self.params()?.raw();
        self.eat(b']')?;
        Some(Envelope { id, method, params })
    }

    /// Where an array's first element starts; `None` where the array ends instead.
    fn first_element(&mut self) -> Option<()> {
        if self.whitespace()? == b']' {
            return None;
        }
        Some(())
    }

    /// Where an array's next element starts, past its comma; `None` where the array ends
    /// instead.
    fn next_element(&mut self) -> Option<()> {
        if self.whitespace()? != b',' {
            return None;
        }
        self.at += 1;
        if self.whitespace()? == b']' {
            return None;
        }
        Some(())
    }

    /// `jsonrpsee_types::TwoPointZero`: a string equal to "2.0".
    fn version(&mut self) -> Option<()> {
        self.eat(b'"')?;
        if self.string()? == "2.0" { Some(()) } else { None }
    }

    /// A `Cow<str>` field: a string.
    fn text(&mut self) -> Option<Cow<'body, str>> {
        self.eat(b'"')?;
        self.string()
    }

    /// An id as the `Identifier` visitor reads it through `deserialize_any`: null, a string, an
    /// unsigned integer that fits `u64`, or `-0`, which `arbitrary_precision` parses as the
    /// signed integer 0 (`parse_any_number`); every other number is visited as a map, refused.
    fn id(&mut self) -> Option<Id<'body>> {
        match self.whitespace()? {
            b'n' => {
                self.literal(b"null")?;
                Some(Id::Null)
            }
            b'"' => {
                self.at += 1;
                Some(Id::Str(self.string()?))
            }
            b'-' => {
                self.at += 1;
                if self.number()? == b"0" { Some(Id::Number(0)) } else { None }
            }
            b'0'..=b'9' => {
                let Ok(digits) = core::str::from_utf8(self.number()?) else { return None };
                match digits.parse() {
                    Ok(number) => Some(Id::Number(number)),
                    Err(_) => None,
                }
            }
            _ => None,
        }
    }

    /// `Option<&RawValue>`: `null` is none; any other value is its bytes, which must be UTF-8
    /// (`SliceRead::end_raw_buffering`).
    fn params(&mut self) -> Option<Params<'body>> {
        if self.whitespace()? == b'n' {
            self.literal(b"null")?;
            return Some(Params::Null);
        }
        let start = self.at;
        self.skip()?;
        let raw = self.bytes.get(start..self.at).expect("a skipped value lies within the body");
        match core::str::from_utf8(raw) {
            Ok(raw) => Some(Params::Raw(raw)),
            Err(_) => None,
        }
    }

    /// A number's bytes after its sign, by `serde_json`'s grammar (`scan_integer`): one leading `0`
    /// or a nonzero digit's digits, then a fraction of at least one digit and an exponent of at
    /// least one digit, each optional.
    fn number(&mut self) -> Option<&'body [u8]> {
        let start = self.at;
        match *self.bytes.get(self.at)? {
            b'0' => {
                self.at += 1;
                if self.bytes.get(self.at).is_some_and(u8::is_ascii_digit) {
                    return None;
                }
            }
            b'1'..=b'9' => self.digits(),
            _ => return None,
        }
        if self.bytes.get(self.at) == Some(&b'.') {
            self.at += 1;
            let integral = self.at;
            self.digits();
            if self.at == integral {
                return None;
            }
        }
        if let Some(b'e' | b'E') = self.bytes.get(self.at) {
            self.at += 1;
            if let Some(b'+' | b'-') = self.bytes.get(self.at) {
                self.at += 1;
            }
            let exponent = self.at;
            self.digits();
            if self.at == exponent {
                return None;
            }
        }
        Some(self.bytes.get(start..self.at).expect("a scanned number lies within the body"))
    }

    fn digits(&mut self) {
        while self.bytes.get(self.at).is_some_and(u8::is_ascii_digit) {
            self.at += 1;
        }
    }

    /// A string whose `"` is taken, as `SliceRead::parse_str` reads it: no control byte, valid
    /// escapes with paired surrogates, UTF-8; borrowed unless it holds an escape.
    fn string(&mut self) -> Option<Cow<'body, str>> {
        let start = self.at;
        loop {
            match *self.bytes.get(self.at)? {
                b'"' => {
                    let text =
                        self.bytes.get(start..self.at).expect("a string lies within the body");
                    let Ok(text) = core::str::from_utf8(text) else { return None };
                    self.at += 1;
                    return Some(Cow::Borrowed(text));
                }
                b'\\' => break,
                0..=0x1F => return None,
                _ => self.at += 1,
            }
        }
        // Decode into one exact allocation: escaped fields never grow a second scratch copy.
        let mut end = self.at;
        loop {
            match *self.bytes.get(end)? {
                b'"' => break,
                b'\\' => end += 2,
                _ => end += 1,
            }
        }
        let mut text = Vec::with_capacity(end - start);
        text.extend_from_slice(
            self.bytes.get(start..self.at).expect("a string lies within the body"),
        );
        loop {
            let byte = *self.bytes.get(self.at)?;
            self.at += 1;
            match byte {
                b'"' => {
                    return match String::from_utf8(text) {
                        Ok(text) => Some(Cow::Owned(text)),
                        Err(_) => None,
                    };
                }
                b'\\' => match self.escape()? {
                    Escape::Byte(decoded) => text.push(decoded),
                    Escape::Unit(unit) => {
                        let decoded = self.character(unit)?;
                        let mut encoded = [0; char::MAX.len_utf8()];
                        text.extend_from_slice(decoded.encode_utf8(&mut encoded).as_bytes());
                    }
                },
                0..=0x1F => return None,
                _ => text.push(byte),
            }
        }
    }

    /// The character a `\u` escape of `unit` begins (`parse_unicode_escape` validating): a lone
    /// trailing surrogate is refused, a leading one needs a `\u` trailing one after it.
    fn character(&mut self, unit: u16) -> Option<char> {
        match unit {
            0xDC00..=0xDFFF => None,
            0xD800..=0xDBFF => {
                self.literal(b"\\u")?;
                let trailing = self.hex()?;
                if !(0xDC00..=0xDFFF).contains(&trailing) {
                    return None;
                }
                let high = u32::from(unit - 0xD800) << 10;
                char::from_u32((high | u32::from(trailing - 0xDC00)) + 0x1_0000)
            }
            _ => char::from_u32(u32::from(unit)),
        }
    }

    /// The escape after a taken `\`.
    fn escape(&mut self) -> Option<Escape> {
        let byte = *self.bytes.get(self.at)?;
        self.at += 1;
        Some(match byte {
            b'"' | b'\\' | b'/' => Escape::Byte(byte),
            b'b' => Escape::Byte(0x08),
            b'f' => Escape::Byte(0x0C),
            b'n' => Escape::Byte(b'\n'),
            b'r' => Escape::Byte(b'\r'),
            b't' => Escape::Byte(b'\t'),
            b'u' => Escape::Unit(self.hex()?),
            _ => return None,
        })
    }

    /// Four hex digits.
    fn hex(&mut self) -> Option<u16> {
        let digits = self.bytes.get(self.at..self.at + 4)?;
        self.at += 4;
        let mut unit = 0_u16;
        for digit in digits {
            let value = match digit {
                b'0'..=b'9' => digit - b'0',
                b'a'..=b'f' => digit - b'a' + 10,
                b'A'..=b'F' => digit - b'A' + 10,
                _ => return None,
            };
            unit = (unit << 4_u32) | u16::from(value);
        }
        Some(unit)
    }

    /// One value skipped as `ignore_value` skips it: JSON, its strings unvalidated beyond their
    /// escapes' syntax and control bytes (`SliceRead::ignore_str`), nested without a depth bound.
    fn skip(&mut self) -> Option<()> {
        let mut open = Open::default();
        loop {
            let opened = match self.whitespace()? {
                b'n' => self.literal(b"null").map(|()| None)?,
                b't' => self.literal(b"true").map(|()| None)?,
                b'f' => self.literal(b"false").map(|()| None)?,
                b'-' => {
                    self.at += 1;
                    let _ = self.number()?;
                    None
                }
                b'0'..=b'9' => {
                    let _ = self.number()?;
                    None
                }
                b'"' => {
                    self.at += 1;
                    self.skip_string()?;
                    None
                }
                b'[' => Some(Container::Array),
                b'{' => Some(Container::Object),
                _ => return None,
            };
            if let Some(container) = opened {
                self.at += 1;
                let close = if container == Container::Object { b'}' } else { b']' };
                if self.whitespace()? != close {
                    open.push(container);
                    self.entry(container)?;
                    continue;
                }
                self.at += 1;
            }
            loop {
                let Some(container) = open.top() else { return Some(()) };
                match self.whitespace()? {
                    b',' => {
                        self.at += 1;
                        self.entry(container)?;
                        break;
                    }
                    b'}' if container == Container::Object => {
                        self.at += 1;
                        open.pop();
                    }
                    b']' if container == Container::Array => {
                        self.at += 1;
                        open.pop();
                    }
                    _ => return None,
                }
            }
        }
    }

    /// The key of the next entry of the open `container`: arrays have no keys.
    fn entry(&mut self, container: Container) -> Option<()> {
        match container {
            Container::Object => self.key(),
            Container::Array => Some(()),
        }
    }

    /// A skipped object's key and its colon.
    fn key(&mut self) -> Option<()> {
        self.eat(b'"')?;
        self.skip_string()?;
        self.eat(b':')
    }

    /// A string whose `"` is taken, skipped.
    fn skip_string(&mut self) -> Option<()> {
        loop {
            let byte = *self.bytes.get(self.at)?;
            self.at += 1;
            match byte {
                b'"' => return Some(()),
                b'\\' => {
                    let _ = self.escape()?;
                }
                0..=0x1F => return None,
                _ => {}
            }
        }
    }
}

/// The arrays and objects open around a skipped value, one bit each (set for an object): 64 in
/// a word, deeper ones in the words beneath it.
#[derive(Default)]
struct Open {
    depth: usize,
    word: u64,
    beneath: Vec<u64>,
}

impl Open {
    fn push(&mut self, container: Container) {
        let bit = bit(self.depth);
        if self.depth > 0 && bit == 0 {
            self.beneath.push(self.word);
            self.word = 0;
        }
        let object = u64::from(container == Container::Object);
        self.word = self.word & !1_u64.unbounded_shl(bit) | object.unbounded_shl(bit);
        self.depth += 1;
    }

    fn pop(&mut self) {
        self.depth -= 1;
        if self.depth > 0 && self.depth.is_multiple_of(64) {
            // reason: a word is pushed beneath at each depth that is a multiple of 64.
            self.word = self.beneath.pop().expect("a word was pushed beneath at this depth");
        }
    }

    /// The innermost open value; `None` when none is open.
    fn top(&self) -> Option<Container> {
        let bit = bit(self.depth.checked_sub(1)?);
        if self.word.unbounded_shr(bit) & 1 == 1 {
            Some(Container::Object)
        } else {
            Some(Container::Array)
        }
    }
}

/// The position of the open value at `depth` within its word.
fn bit(depth: usize) -> u32 {
    u32::try_from(depth % 64).expect("a remainder of 64 fits 32 bits")
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonrpsee::types::{InvalidRequest, Notification, TwoPointZero};
    use serde::Deserialize;
    use serde_json::value::RawValue;

    /// The serde envelope the one-pass reader replaced: `jsonrpsee_types::Request`'s fields with
    /// its derived semantics, its id read by one visitor accepting what `Id`'s untagged derive
    /// accepts.
    #[derive(Deserialize)]
    struct Reference<'a> {
        #[expect(dead_code, reason = "parsed only to refuse any version but 2.0")]
        jsonrpc: TwoPointZero,
        #[serde(borrow)]
        id: Identifier<'a>,
        #[serde(borrow)]
        method: Cow<'a, str>,
        #[serde(borrow)]
        params: Option<&'a RawValue>,
    }

    struct Identifier<'a>(Id<'a>);

    impl<'de: 'a, 'a> Deserialize<'de> for Identifier<'a> {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Visitor;
            impl<'de> serde::de::Visitor<'de> for Visitor {
                type Value = Identifier<'de>;
                fn expecting(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                    formatter.write_str("null, an unsigned integer or a string")
                }
                fn visit_unit<E>(self) -> Result<Self::Value, E> {
                    Ok(Identifier(Id::Null))
                }
                fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                    Ok(Identifier(Id::Number(v)))
                }
                fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                    match u64::try_from(v) {
                        Ok(unsigned) => Ok(Identifier(Id::Number(unsigned))),
                        Err(_) => Err(E::invalid_value(serde::de::Unexpected::Signed(v), &self)),
                    }
                }
                fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
                    Ok(Identifier(Id::Str(Cow::Borrowed(v))))
                }
                fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                    Ok(Identifier(Id::Str(Cow::Owned(v.to_owned()))))
                }
                fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                    Ok(Identifier(Id::Str(Cow::Owned(v))))
                }
            }
            deserializer.deserialize_any(Visitor)
        }
    }

    /// What a body's envelope answers from: the id, the method and the raw params.
    type Fields<'a> = Option<(Id<'a>, Cow<'a, str>, Option<&'a str>)>;

    fn reference(body: &[u8]) -> Fields<'_> {
        match serde_json::from_slice::<Reference<'_>>(body) {
            Ok(envelope) => {
                Some((envelope.id.0, envelope.method, envelope.params.map(RawValue::get)))
            }
            Err(_) => None,
        }
    }

    fn candidate(body: &[u8]) -> Fields<'_> {
        Envelope::parse(body).map(|envelope| (envelope.id, envelope.method, envelope.params))
    }

    #[test]
    fn refusal_fields_match_the_sdk_without_a_second_string_scratch() {
        let compare = |body: &[u8]| {
            let invalid = serde_json::from_slice::<InvalidRequest<'_>>(body).map(|value| value.id);
            match invalid {
                Ok(id) => assert_eq!(
                    super::invalid(body),
                    Some(id),
                    "SDK refusal id differs for {:?}",
                    String::from_utf8_lossy(body)
                ),
                Err(error) => assert!(
                    super::invalid(body).is_none(),
                    "SDK refused {:?}: {error}",
                    String::from_utf8_lossy(body)
                ),
            }
            assert_eq!(
                notification(body),
                serde_json::from_slice::<Notification<'_, Option<&RawValue>>>(body).is_ok(),
                "SDK notification differs for {:?}",
                String::from_utf8_lossy(body)
            );
        };
        for body in [
            &br#"["2.0","method",[]]"#[..],
            br#"["2.0","method"]"#,
            br#"[1]"#,
            br#"["a\u0020b"]"#,
            br#"{"id":1,"id":2}"#,
            br#"{"jsonrpc":"2.0","method":"x","id":[],"params":null}"#,
            br#"{"jsonrpc":"2.0","method":"x","id":0,"id":[],"params":null}"#,
            br#"{"id":"\ud800"}"#,
            br#"{"id":-0}"#,
            br#"{"id":1e0}"#,
        ] {
            compare(body);
        }
        let mut generator = Generator(Random(0x734E_82AD_9001_2FF1));
        for _ in 0..20_000 {
            compare(&generator.body());
        }
    }

    #[test]
    fn batch_entries_match_the_sdks_borrowed_raw_values() {
        let mut generator = Generator(Random(0x7CAB_D773_3E20_814F));
        for _ in 0..20_000 {
            let mut bytes = vec![b'['];
            bytes.extend_from_slice(&generator.body());
            bytes.extend_from_slice(b",0,{}]");
            let expected = match serde_json::from_slice::<Vec<&RawValue>>(&bytes) {
                Ok(entries) => Some(
                    entries.into_iter().map(|entry| entry.get().as_bytes()).collect::<Vec<_>>(),
                ),
                Err(_) => None,
            };
            let actual = batch(&bytes).map(|entries| entries.collect::<Vec<_>>());
            assert_eq!(actual, expected, "{:?}", String::from_utf8_lossy(&bytes));
        }
    }

    #[test]
    fn batch_entry_count_does_not_allocate_a_reference_vector() {
        let mut body = vec![b'['];
        for _ in 0..100_000 {
            body.extend_from_slice(b"0,");
        }
        let _ = body.pop();
        body.push(b']');
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        assert_eq!(batch(&body).unwrap().count(), 100_000);
        let used = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(used.bytes, 0);
    }

    /// SplitMix64: the generator's deterministic randomness.
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            mixed ^ (mixed >> 31)
        }

        fn below(&mut self, bound: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
        }

        /// True `percent` times in a hundred.
        fn chance(&mut self, percent: usize) -> bool {
            self.below(100) < percent
        }

        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len())]
        }
    }

    const NAMES: [&str; 4] = ["jsonrpc", "id", "method", "params"];
    const UNKNOWN: [&str; 9] =
        ["", "foo", "jsonrpc2", "Id", "METHOD", "param", "idd", "method ", "\u{e9}"];
    const SPACES: [&[u8]; 8] =
        [b" ", b"\t", b"\n", b"\r", b"  \r\n\t", b"\x0b", b"\x0c", b"\xc2\xa0"];
    const NUMBERS: [&str; 30] = [
        "0",
        "1",
        "7",
        "-0",
        "-1",
        "01",
        "00",
        "-01",
        "1.0",
        "0.5",
        "1e5",
        "1E+2",
        "1e-2",
        "-0.0",
        "-0e0",
        "18446744073709551615",
        "18446744073709551616",
        "99999999999999999999999",
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775808",
        "1.",
        "1e",
        "1e+",
        "-",
        "--1",
        "0x1",
        "+1",
        ".5",
        "2.0",
    ];
    const PIECES: [&[u8]; 33] = [
        b"a",
        b"2.0",
        b"chain_getHeader",
        b" ",
        b"0x07",
        b"\\\"",
        b"\\\\",
        b"\\/",
        b"\\b",
        b"\\f",
        b"\\n",
        b"\\r",
        b"\\t",
        b"\\u0041",
        b"\\u00e9",
        b"\\u002e",
        b"\\u002E",
        b"\\uD83D\\uDE00",
        b"\\ud83d\\ude00",
        b"\\uD800",
        b"\\uDC00",
        b"\\uD800\\u0041",
        b"\\uD800x",
        b"\\uD800\\n",
        b"\\x",
        b"\\u12",
        b"\\uZZZZ",
        b"\xc3\xa9",
        b"\xf0\x9f\x98\x80",
        b"\xff",
        b"\xc3",
        b"\xed\xa0\x80",
        b"\x01",
    ];

    /// The generator of one body: values, fields, separators and whitespace drawn at random,
    /// valid most of the time and broken in every way the reader has to refuse.
    struct Generator(Random);

    impl Generator {
        fn space(&mut self, out: &mut Vec<u8>) {
            if self.0.chance(25) {
                // reason: whitespace JSON refuses (the last three) stays rare, so most bodies
                // reach the fields.
                let spaces = if self.0.chance(2) { &SPACES[..] } else { &SPACES[..5] };
                out.extend_from_slice(self.0.pick(spaces));
            }
        }

        /// A string's bytes after its opening quote, with its closing quote.
        fn string_body(&mut self, out: &mut Vec<u8>, base: &str) {
            for character in base.chars() {
                if self.0.chance(15) {
                    let unit = u32::from(character);
                    if unit < 0x1_0000 {
                        let escaped = if self.0.chance(50) {
                            format!("\\u{unit:04x}")
                        } else {
                            format!("\\u{unit:04X}")
                        };
                        out.extend_from_slice(escaped.as_bytes());
                        continue;
                    }
                }
                out.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes());
            }
            if self.0.chance(4) {
                for _ in 0..self.0.below(4) {
                    out.extend_from_slice(self.0.pick(&PIECES));
                }
            }
            out.push(b'"');
        }

        fn string(&mut self, out: &mut Vec<u8>, base: &str) {
            out.push(b'"');
            self.string_body(out, base);
        }

        fn number(&mut self, out: &mut Vec<u8>) {
            if self.0.chance(70) {
                out.extend_from_slice(self.0.pick(&NUMBERS).as_bytes());
            } else {
                out.extend_from_slice(self.0.next().to_string().as_bytes());
            }
        }

        /// Any value, nested at most `depth` deep, occasionally very deep.
        fn value(&mut self, out: &mut Vec<u8>, depth: usize) {
            self.space(out);
            match self.0.below(if depth == 0 { 7 } else { 10 }) {
                0 => out.extend_from_slice(b"null"),
                1 => out.extend_from_slice(self.0.pick(&[
                    &b"true"[..],
                    b"false",
                    b"nul",
                    b"tru",
                    b"nulll",
                ])),
                2 | 3 => self.number(out),
                4..=6 => {
                    let base = *self.0.pick(&[
                        "",
                        "a",
                        "0x07",
                        "chain_getHeader",
                        "\u{e9}t\u{e9}",
                        "\u{1f600}",
                    ]);
                    self.string(out, base);
                }
                7 if self.0.chance(3) => {
                    let deep = 1 + self.0.below(300);
                    out.extend(core::iter::repeat_n(b'[', deep));
                    out.extend(core::iter::repeat_n(b']', deep));
                }
                7 | 8 => {
                    out.push(b'[');
                    let count = self.0.below(4);
                    for index in 0..count {
                        if index > 0 {
                            self.separator(out, b',');
                        }
                        self.value(out, depth - 1);
                    }
                    self.space(out);
                    out.push(b']');
                }
                _ => {
                    out.push(b'{');
                    let count = self.0.below(4);
                    for index in 0..count {
                        if index > 0 {
                            self.separator(out, b',');
                        }
                        self.space(out);
                        let base = *self.0.pick(&UNKNOWN);
                        self.string(out, base);
                        self.separator(out, b':');
                        self.value(out, depth - 1);
                    }
                    self.space(out);
                    out.push(b'}');
                }
            }
        }

        /// `separator`, rarely missing, doubled or another.
        fn separator(&mut self, out: &mut Vec<u8>, separator: u8) {
            self.space(out);
            match self.0.below(300) {
                0 => {}
                1 => out.extend_from_slice(&[separator, separator]),
                2 => out.push(*self.0.pick(b",:;")),
                _ => out.push(separator),
            }
            self.space(out);
        }

        /// A field's value: mostly the kind the field takes, sometimes any value.
        fn field(&mut self, out: &mut Vec<u8>, name: &str) {
            if self.0.chance(3) {
                return self.value(out, 3);
            }
            self.space(out);
            match name {
                "jsonrpc" if self.0.chance(80) => out.extend_from_slice(b"\"2.0\""),
                "jsonrpc" => {
                    let version = *self.0.pick(&[
                        "\"2.0\"",
                        "\"2.0\"",
                        "\"2\\u002e0\"",
                        "\"\\u0032.0\"",
                        "\"1.0\"",
                        "\"2.0 \"",
                        "\"2.00\"",
                        "2.0",
                        "null",
                        "\"2.0",
                    ]);
                    out.extend_from_slice(version.as_bytes());
                }
                "id" => match self.0.below(4) {
                    0 | 1 => self.number(out),
                    2 => {
                        let base = *self.0.pick(&["", "1", "seven", "a\u{e9}", "\u{1f600}"]);
                        self.string(out, base);
                    }
                    _ => out.extend_from_slice(self.0.pick(&[&b"null"[..], b"true", b"[]", b"{}", b"[1]"])),
                },
                "method" => {
                    let base = *self.0.pick(&["chain_getHeader", "state_getStorage", "", "m\u{e9}thod"]);
                    self.string(out, base);
                }
                _ => match self.0.below(4) {
                    0 => out.extend_from_slice(self.0.pick(&[&b"null"[..], b"nul", b"[]", b"{}"])),
                    1 => out.extend_from_slice(br#"["0x0707070707070707070707070707070707070707070707070707070707070707","0x00"]"#),
                    _ => self.value(out, 4),
                },
            }
        }

        /// One body: an object of fields, sometimes the four-element array form, then mutated.
        fn body(&mut self) -> Vec<u8> {
            let mut out = Vec::new();
            self.space(&mut out);
            if self.0.chance(10) {
                out.push(b'[');
                let count = self.0.below(7);
                for index in 0..count {
                    if index > 0 {
                        self.separator(&mut out, b',');
                    }
                    let name = NAMES[index.min(3)];
                    self.field(&mut out, name);
                }
                self.space(&mut out);
                out.push(b']');
            } else {
                let mut names =
                    NAMES.iter().copied().filter(|_| self.0.chance(97)).collect::<Vec<_>>();
                for _ in 0..self.0.below(4) {
                    if self.0.chance(90) {
                        names.push(*self.0.pick(&UNKNOWN));
                    } else {
                        names.push(*self.0.pick(&NAMES));
                    }
                }
                for index in (1..names.len()).rev() {
                    names.swap(index, self.0.below(index + 1));
                }
                out.push(b'{');
                for (index, name) in names.iter().enumerate() {
                    if index > 0 {
                        self.separator(&mut out, b',');
                    }
                    self.space(&mut out);
                    self.string(&mut out, name);
                    self.separator(&mut out, b':');
                    if NAMES.contains(name) {
                        self.field(&mut out, name);
                    } else {
                        self.value(&mut out, 3);
                    }
                }
                if self.0.chance(3) {
                    out.push(b',');
                }
                self.space(&mut out);
                out.push(b'}');
            }
            if self.0.chance(2) {
                out.extend_from_slice(self.0.pick(&[&b"x"[..], b"}", b",", b"{}", b"\0", b"]"]));
            }
            self.space(&mut out);
            if self.0.chance(5) {
                for _ in 0..1 + self.0.below(3) {
                    self.mutate(&mut out);
                }
            }
            out
        }

        /// A byte flipped, removed, inserted or a span repeated.
        fn mutate(&mut self, out: &mut Vec<u8>) {
            if out.is_empty() {
                return;
            }
            let at = self.0.below(out.len());
            match self.0.below(4) {
                0 => out[at] ^= 1 << self.0.below(8),
                1 => {
                    let _ = out.remove(at);
                }
                2 => {
                    let byte = *self.0.pick(b"{}[],:\"\\ 0-.eEnu\xff\x80");
                    out.insert(at, byte);
                }
                _ => {
                    let end = (at + self.0.below(8)).min(out.len());
                    let span = out[at..end].to_vec();
                    let _ = out.splice(at..at, span);
                }
            }
        }
    }

    /// The bodies of `cases` cases, each compared with serde's reading of it; a twentieth also
    /// cut at every offset, each cut one case. The failures, escaped, and the count of bodies
    /// serde accepted.
    fn differential(seed: u64, cases: usize) -> (Vec<String>, usize) {
        let mut generator = Generator(Random(seed));
        let (mut failures, mut accepted, mut run) = (Vec::new(), 0, 0);
        let mut compare = |body: &[u8]| {
            let expected = reference(body);
            accepted += usize::from(expected.is_some());
            if candidate(body) != expected && failures.len() < 20 {
                failures.push(body.escape_ascii().to_string());
            }
        };
        while run < cases {
            let body = generator.body();
            compare(&body);
            run += 1;
            if generator.0.chance(1) {
                for end in 0..body.len() {
                    compare(&body[..end]);
                }
                run += body.len();
            }
        }
        (failures, accepted)
    }

    /// The reader answers every generated body as serde does, a few seconds' worth.
    #[test]
    fn the_reader_answers_generated_bodies_as_serde() {
        let (failures, accepted) = differential(0x5EED, 60_000);
        assert!(failures.is_empty(), "{failures:?}");
        assert!(accepted > 3_000, "{accepted} accepted bodies");
    }

    /// Bodies at each rule's edge, answered as serde answers them.
    #[test]
    fn the_reader_answers_edge_bodies_as_serde() {
        let bodies: [&[u8]; 24] = [
            br#"{"jsonrpc":"2.0","id":1,"method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":-0,"method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":-0.0,"method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":18446744073709551615,"method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":18446744073709551616,"method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":1e0,"method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":"\uD83D\uDE00","method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":"\uD83D","method":"m"}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m","x":"\uD800"}"#,
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"m\",\"x\":\"\xff\"}",
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"m\",\"params\":[\"\xff\"]}",
            br#"{"jsonrpc":"2.0","id":1,"method":"m","params":["\uD800"]}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m","params":null}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m","params":nul}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m","id":2}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m","foo":1,"foo":2}"#,
            br#"{"json\u0072pc":"2\u002e0","id":1,"meth\u006fd":"m"}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m",}"#,
            br#"["2.0",1,"m",[1]]"#,
            br#"["2.0",1,"m"]"#,
            br#"["2.0",1,"m",null,5]"#,
            br#"{"jsonrpc":"2.0","id":1,"method":"m","params":[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[1]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]}"#,
            b" \n{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"m\"}\r\n\t",
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"m\"}\x0b",
        ];
        for body in bodies {
            assert!(candidate(body) == reference(body), "{}", body.escape_ascii());
        }
    }
}
