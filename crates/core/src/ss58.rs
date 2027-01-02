//! SS58 addresses of 32-byte accounts in a chain's declared format.

/// Space for the longest address, including a two-byte format and checksum.
pub const MAX_TEXT: usize = 50;

const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const RADIX: u32 = 58;
const GROUP: usize = 5;
const TWO_BYTE_START: u16 = 64;
const DIVISOR: u64 = 58_u64.pow(5);
/// Width of the account identifier, without prefix or checksum.
pub const ACCOUNT_BYTES: usize = 32;
const BODY: usize = 2 + ACCOUNT_BYTES;
const FRAME: usize = BODY + 2;
const WORDS: usize = FRAME / size_of::<u32>();
const LIMB: usize = 3;
/// How many values a limb has.
const LIMB_VALUES: u64 = 1 << 24;
const LIMBS: usize = FRAME / LIMB;
const GROUPS: usize = MAX_TEXT / GROUP;
/// The value of a one in each limb of a frame, as groups of digits.
const PLACES: [[u32; GROUPS]; LIMBS] = places();
const DOMAIN: &[u8; 7] = b"SS58PRE";

/// The chain's non-reserved 14-bit network number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Format(u16);

/// The check that rejected an SS58 account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The last two bytes differ from the hash of the address.
    ChecksumMismatch,
    /// A character is outside the base58 alphabet.
    InvalidDigit,
    /// The frame has the wrong width or number of leading zeroes.
    InvalidLength,
    /// The prefix differs from the chain's canonical prefix.
    PrefixMismatch,
    /// The input exceeds the maximum encoded length.
    TextTooLong,
}

impl DecodeError {
    /// Human-readable reason naming `format` when the prefix differs.
    pub fn reason(self, format: u16) -> String {
        match self {
            Self::ChecksumMismatch => String::from("invalid checksum"),
            Self::InvalidDigit => String::from("invalid base58 character"),
            Self::InvalidLength => String::from("invalid length or leading zeroes"),
            Self::PrefixMismatch => format!("expected SS58 prefix {format}"),
            Self::TextTooLong => format!("SS58 account exceeds {MAX_TEXT} characters"),
        }
    }
}

impl Format {
    /// Returns the format for a non-reserved 14-bit network number.
    pub const fn bind(number: u16) -> Option<Self> {
        match number {
            0..=45 | 48..=16383 => Some(Self(number)),
            46 | 47 | 16384.. => None,
        }
    }

    /// The declared SS58 prefix.
    pub const fn number(self) -> u16 {
        self.0
    }

    /// Writes the address into `output` and returns the part it occupies.
    pub fn encode<'output>(
        self,
        account: &[u8; ACCOUNT_BYTES],
        output: &'output mut [u8; MAX_TEXT],
    ) -> &'output str {
        let mut bytes = [0; FRAME];
        let (body, check) = bytes.split_first_chunk_mut().expect("the frame begins with the body");
        *body.first_chunk_mut().expect("the body begins with the prefix") = self.prefix();
        *body.last_chunk_mut().expect("the body ends with the account") = *account;
        *check.first_chunk_mut().expect("the frame ends with the checksum") = self.checksum(body);

        // reason: the limbs are narrow enough that twelve products add up in a word, so no sum
        // wraps, and only the sums carry into the next group.
        let mut sums = [0_u64; GROUPS];
        let (limbs, _) = bytes.as_chunks::<LIMB>();
        // reason: the table has one row of places for each limb of the frame.
        for (&[high, middle, low], places) in limbs.iter().zip(&PLACES) {
            let limb = u32::from_be_bytes([0, high, middle, low]);
            // reason: a row of places has one for each sum.
            for (sum, &place) in sums.iter_mut().zip(places) {
                *sum = sum.wrapping_add(u64::from(limb) * u64::from(place));
            }
        }
        let mut carry = 0;
        let (groups, _) = output.as_chunks_mut::<GROUP>();
        // reason: the longest address has as many groups of digits as there are sums.
        for (group, sum) in groups.iter_mut().rev().zip(sums.iter().rev()) {
            let value = sum + carry;
            carry = value / DIVISOR;
            let mut digits = u32::try_from(value % DIVISOR).expect("a group fits in a word");
            for digit in group.iter_mut().rev() {
                let index = usize::try_from(digits % RADIX).expect("a digit fits in a byte");
                *digit = *ALPHABET.get(index).expect("the alphabet has one entry per digit");
                digits /= RADIX;
            }
        }
        let padding = output.iter().take_while(|&&byte| byte == b'1').count();
        let zeroes = zeroes(&bytes) - self.padding();
        let used = output.get(padding - zeroes..).expect("the buffer holds every leading zero");
        str::from_utf8(used).expect("the address alphabet is ASCII")
    }

    /// Returns the account only for a canonical address with this prefix and a valid checksum.
    pub fn decode(self, text: &str) -> Result<[u8; ACCOUNT_BYTES], DecodeError> {
        if text.len() > MAX_TEXT {
            return Err(DecodeError::TextTooLong);
        }
        let mut words = [0_u32; WORDS];
        for byte in text.bytes() {
            let digit = ALPHABET
                .iter()
                .position(|&letter| letter == byte)
                .ok_or(DecodeError::InvalidDigit)?;
            let mut carry = u32::try_from(digit).expect("a digit fits in a byte");
            for word in words.iter_mut().rev() {
                (*word, carry) = word.carrying_mul(RADIX, carry);
            }
            if carry != 0 {
                return Err(DecodeError::InvalidLength);
            }
        }
        let bytes = words.map(u32::to_be_bytes);
        let bytes = bytes.as_flattened();
        let (body, check) =
            bytes.split_first_chunk::<BODY>().expect("the frame begins with the body");
        let padding = match *body {
            [0, 0..=63, ..] => 1,
            [64..=u8::MAX, ..] => 0,
            _ => return Err(DecodeError::InvalidLength),
        };
        let ones = text.bytes().take_while(|&byte| byte == b'1').count();
        if zeroes(bytes) != ones + padding {
            return Err(DecodeError::InvalidLength);
        }
        if !body.starts_with(&self.prefix()) {
            return Err(DecodeError::PrefixMismatch);
        }
        if check != self.checksum(body) {
            return Err(DecodeError::ChecksumMismatch);
        }
        Ok(*body.last_chunk().expect("the body ends with the account"))
    }

    fn prefix(self) -> [u8; 2] {
        let [low, high] = self.0.to_le_bytes();
        if self.0 < TWO_BYTE_START {
            [0, low]
        } else {
            [0x40 | (low >> 2_u32), high | (low << 6_u32)]
        }
    }

    fn padding(self) -> usize {
        usize::from(self.0 < TWO_BYTE_START)
    }

    fn checksum(self, body: &[u8; BODY]) -> [u8; 2] {
        let mut message = [0; DOMAIN.len() + BODY];
        *message.last_chunk_mut().expect("the body follows the domain") = *body;
        let input = message.get_mut(self.padding()..).expect("at most one prefix byte is padding");
        *input.first_chunk_mut().expect("the domain precedes the address") = *DOMAIN;
        let [first, second, ..] = sp_crypto_hashing::blake2_512(input);
        [first, second]
    }
}

const fn places() -> [[u32; GROUPS]; LIMBS] {
    let mut places = [[0; GROUPS]; LIMBS];
    let mut place = [0_u64; GROUPS];
    let [.., unit] = &mut place;
    *unit = 1;
    let mut limbs = places.as_mut_slice();
    // Bound: each pass fills one limb's places, from the last limb to the first.
    while let Some((limb, earlier)) = limbs.split_last_mut() {
        limbs = earlier;
        let (mut groups, mut values) = (limb.as_mut_slice(), place.as_mut_slice());
        let mut carry = 0;
        // Bound: each pass fills one group, from the last to the first.
        while let (Some((group, higher)), Some((value, rest))) =
            (groups.split_last_mut(), values.split_last_mut())
        {
            (groups, values) = (higher, rest);
            // reason: a group's value is below `DIVISOR`, which fits in a word.
            let [first, second, third, fourth, ..] = value.to_le_bytes();
            *group = u32::from_le_bytes([first, second, third, fourth]);
            let next = *value * LIMB_VALUES + carry;
            *value = next % DIVISOR;
            carry = next / DIVISOR;
        }
    }
    places
}

fn zeroes(bytes: &[u8]) -> usize {
    bytes.iter().take_while(|&&byte| byte == 0).count()
}

#[cfg(test)]
mod tests {
    use sp_core::crypto::{AccountId32, Ss58Codec as _};

    use super::*;

    #[test]
    fn addresses_match_both_prefix_widths_and_keep_leading_zeroes() {
        let mut leading = [255; 32];
        leading[..5].fill(0);
        let mut high = [0; 32];
        high[0] = 128;
        for (number, key, address) in [
            (0, [0; 32], "111111111111111111111111111111111HC1"),
            (0, leading, "111111Cd4BX7vopdUjCBe56dfR9Mw86iDpdcAZbJ2yE6Dx"),
            (42, [7; 32], "5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o1n"),
            (63, [255; 32], "7PPDYVeobcyWzktgy5JXAg2CN49pWjJK5CTQNkAGdj4D1d4g"),
            (64, high, "cEYU2taLnhdFrjgtEq16x4EjQV8jHYxpyFfx2mxxuMTVWtLmt"),
            (105, [0; 32], "gkKH52LJ2UumhVBim1n3mCsSj3ctj3GkV8JLVLdhJakxmDwGq"),
            (
                1000,
                core::array::from_fn(|index| u8::try_from(index).unwrap()),
                "vjdHX4Qs7vTvWxmj6vceoUvigWYXFjo2xWAtaPjCKPUCxK4yh",
            ),
            (16383, [255; 32], "yNb7j1viLcZunrTHozyfJPTZJrprRSPpY485Lwzq1CFK2z3Nk"),
        ] {
            let format = Format::bind(number).unwrap();
            let mut output = [0; MAX_TEXT];
            let encoded = format.encode(&key, &mut output);
            assert_eq!(encoded, address);
            assert_eq!(format.decode(encoded), Ok(key));
        }
    }

    #[test]
    fn every_network_number_agrees_with_the_sdk() {
        let key = [0xA5; 32];
        let account = AccountId32::new(key);
        for number in 0_u16..=16383 {
            let version = number.into();
            let format = Format::bind(number);
            assert_eq!(format.is_some(), AccountId32::format_is_allowed(version));
            if let Some(format) = format {
                let address = account.to_ss58check_with_version(version);
                assert_eq!(format.encode(&key, &mut [0; MAX_TEXT]), address);
                assert_eq!(format.decode(&address), Ok(key));
            }
        }
    }

    #[test]
    fn only_a_canonical_address_on_the_selected_chain_decodes() {
        for number in [46, 47, 16384, u16::MAX] {
            assert!(Format::bind(number).is_none());
        }
        let format = Format::bind(42).unwrap();
        for (address, error) in [
            ("5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o1m", DecodeError::ChecksumMismatch),
            ("5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o10", DecodeError::InvalidDigit),
            ("5bNZKA9NdaqiahFNmUx76DtGoXx8nz6mb7HsGvHT89tQDsUx", DecodeError::PrefixMismatch),
            ("5hADa9gn1siSjkeqg1q8U89hT26RrAjHn3qztbvkb1UtWKCd", DecodeError::PrefixMismatch),
            ("gkKH52LJ2UumhVBim1n3mCsSj3ctj3GkV8JLVLdhJakxmDwGq", DecodeError::PrefixMismatch),
            ("Zp1JfEjUEq2zQ9WDPD6W1RFo7FQgj1t5gUhTvhEKvWu1gm7YR", DecodeError::PrefixMismatch),
            ("", DecodeError::InvalidLength),
            (&"z".repeat(MAX_TEXT), DecodeError::InvalidLength),
            (&"1".repeat(MAX_TEXT + 1), DecodeError::TextTooLong),
        ] {
            assert_eq!(format.decode(address), Err(error), "{address}");
        }
        let zero = Format::bind(0).unwrap();
        for address in
            ["11111111111111111111111111111111HC1", "1111111111111111111111111111111111HC1"]
        {
            assert_eq!(zero.decode(address), Err(DecodeError::InvalidLength));
        }
    }
}
