//! A 256-bit integer, for decimals with more digits than an `i128` holds.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A signed 256-bit integer in two's complement.
///
/// It only stores, compares and prints values; there is no arithmetic.
// The derived order is the numeric one, because `high` comes first.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct I256 {
    high: i128,
    low: u128,
}

impl I256 {
    /// The integer `high * 2^128 + low`.
    pub const fn from_parts(high: i128, low: u128) -> Self {
        Self { high, low }
    }

    /// The upper 128 bits, which have the sign, and the lower 128 bits.
    pub const fn to_parts(self) -> (i128, u128) {
        (self.high, self.low)
    }

    /// From big-endian two's complement.
    pub fn from_be_bytes(bytes: [u8; 32]) -> Self {
        let mut halves = [[0u8; 16]; 2];
        halves[0].copy_from_slice(&bytes[..16]);
        halves[1].copy_from_slice(&bytes[16..]);
        Self {
            high: i128::from_be_bytes(halves[0]),
            low: u128::from_be_bytes(halves[1]),
        }
    }

    /// From big-endian two's complement of any length. `None` if the value does
    /// not fit.
    pub fn from_be_slice(bytes: &[u8]) -> Option<Self> {
        let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
        let fill = if negative { 0xff } else { 0 };
        let (high, low) = bytes.split_at(bytes.len().saturating_sub(32));
        let mut out = [fill; 32];
        out[32 - low.len()..].copy_from_slice(low);
        let value = Self::from_be_bytes(out);
        (high.iter().all(|&b| b == fill) && (value.high < 0) == negative).then_some(value)
    }

    /// As big-endian two's complement.
    pub fn to_be_bytes(self) -> [u8; 32] {
        let mut out = [0; 32];
        out[..16].copy_from_slice(&self.high.to_be_bytes());
        out[16..].copy_from_slice(&self.low.to_be_bytes());
        out
    }

    /// The number divided by 10 to the power of `scale`, with all `scale` digits after
    /// the decimal point.
    pub fn to_decimal_string(self, scale: u8) -> String {
        let integer = self.to_string();
        if scale == 0 {
            return integer;
        }
        let (sign, digits) = match integer.strip_prefix('-') {
            Some(digits) => ("-", digits),
            None => ("", integer.as_str()),
        };
        let scale = usize::from(scale);
        let digits = format!("{digits:0>width$}", width = scale + 1);
        let (whole, fraction) = digits.split_at(digits.len() - scale);
        format!("{sign}{whole}.{fraction}")
    }

    /// Four 64-bit words, from the highest to the lowest.
    pub(crate) fn to_words(self) -> [i64; 4] {
        [
            (self.high >> 64) as i64,
            self.high as i64,
            (self.low >> 64) as i64,
            self.low as i64,
        ]
    }

    pub(crate) fn from_words(words: [i64; 4]) -> Self {
        let join = |a: i64, b: i64| (u128::from(a as u64) << 64) | u128::from(b as u64);
        Self {
            high: join(words[0], words[1]) as i128,
            low: join(words[2], words[3]),
        }
    }

    fn negate(self) -> Self {
        let (low, carry) = (!self.low).overflowing_add(1);
        Self {
            high: (!self.high).wrapping_add(i128::from(carry)),
            low,
        }
    }
}

impl From<i128> for I256 {
    fn from(value: i128) -> Self {
        Self {
            high: value >> 127,
            low: value as u128,
        }
    }
}

impl TryFrom<I256> for i128 {
    type Error = ();

    fn try_from(value: I256) -> Result<Self, ()> {
        let low = value.low as i128;
        (value == I256::from(low)).then_some(low).ok_or(())
    }
}

const DIGITS_PER_STEP: usize = 9;
const STEP: u64 = 1_000_000_000;

impl fmt::Display for I256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let negative = self.high < 0;
        // As an unsigned number, this is right for the smallest value too.
        let magnitude = if negative { self.negate() } else { *self };
        // 32-bit limbs from the highest, so that a remainder and a limb fit in a u64.
        let mut limbs = [0u32; 8];
        for (limb, bytes) in limbs
            .iter_mut()
            .zip(magnitude.to_be_bytes().as_chunks::<4>().0)
        {
            *limb = bytes.iter().fold(0, |n, &b| (n << 8) | u32::from(b));
        }
        let mut groups = Vec::new();
        while limbs != [0; 8] {
            let mut remainder = 0;
            for limb in &mut limbs {
                let n = (remainder << 32) | u64::from(*limb);
                *limb = (n / STEP) as u32;
                remainder = n % STEP;
            }
            groups.push(remainder);
        }
        let mut digits = groups.pop().unwrap_or(0).to_string();
        for group in groups.iter().rev() {
            digits.push_str(&format!("{group:0DIGITS_PER_STEP$}"));
        }
        f.pad_integral(!negative, "", &digits)
    }
}

/// The text is not an integer, or not one of 256 bits.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a 256-bit integer")]
pub struct ParseI256Error;

impl FromStr for I256 {
    type Err = ParseI256Error;

    fn from_str(s: &str) -> Result<Self, ParseI256Error> {
        let (negative, digits) = match s.strip_prefix('-') {
            Some(digits) => (true, digits),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ParseI256Error);
        }
        // 32-bit limbs from the lowest.
        let mut limbs = [0u32; 8];
        for digit in digits.bytes() {
            let mut carry = u64::from(digit - b'0');
            for limb in &mut limbs {
                let n = u64::from(*limb) * 10 + carry;
                *limb = n as u32;
                carry = n >> 32;
            }
            if carry != 0 {
                return Err(ParseI256Error);
            }
        }
        let half = |limbs: &[u32]| {
            limbs
                .iter()
                .rev()
                .fold(0u128, |n, &limb| (n << 32) | u128::from(limb))
        };
        let magnitude = Self {
            high: half(&limbs[4..]) as i128,
            low: half(&limbs[..4]),
        };
        let value = if negative {
            magnitude.negate()
        } else {
            magnitude
        };
        // A wrong sign means that the magnitude needs all 256 bits.
        if value != Self::default() && (value.high < 0) != negative {
            return Err(ParseI256Error);
        }
        Ok(value)
    }
}

/// As text, because JSON numbers are not exact for so many digits.
impl Serialize for I256 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for I256 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: I256 = I256::from_parts(i128::MAX, u128::MAX);
    const MIN: I256 = I256::from_parts(i128::MIN, 0);

    #[test]
    fn decimals_follow_their_scale() {
        for (value, scale, want) in [
            (1234, 2, "12.34"),
            (-5, 2, "-0.05"),
            (0, 3, "0.000"),
            (1234, 0, "1234"),
            (-100, 2, "-1.00"),
        ] {
            assert_eq!(I256::from(value).to_decimal_string(scale), want);
        }
    }

    #[test]
    fn text_and_words_round_trip() {
        let max = "57896044618658097711785492504343953926634992332820282019728792003956564819967";
        let min = "-57896044618658097711785492504343953926634992332820282019728792003956564819968";
        for (value, text) in [
            (I256::from(0), "0"),
            (I256::from(-1), "-1"),
            (I256::from(1_000_000_000), "1000000000"),
            (I256::from(i128::MIN), &i128::MIN.to_string()),
            (
                I256::from_parts(1, 0),
                "340282366920938463463374607431768211456",
            ),
            (
                I256::from_parts(-1, 0),
                "-340282366920938463463374607431768211456",
            ),
            (MAX, max),
            (MIN, min),
        ] {
            assert_eq!(value.to_string(), text);
            assert_eq!(text.parse(), Ok(value));
            assert_eq!(I256::from_words(value.to_words()), value);
            assert_eq!(I256::from_be_bytes(value.to_be_bytes()), value);
        }
        // One more than the largest, one less than the smallest, and not integers.
        for text in [
            "57896044618658097711785492504343953926634992332820282019728792003956564819968",
            "-57896044618658097711785492504343953926634992332820282019728792003956564819969",
            &"9".repeat(90),
            "",
            "-",
            "1.5",
        ] {
            assert!(text.parse::<I256>().is_err(), "{text}");
        }
    }

    #[test]
    fn bytes_of_any_length() {
        for (bytes, value) in [
            (&[][..], Some(0)),
            (&[0x7f], Some(127)),
            (&[0x80], Some(-128)),
            (&[0xff; 40], Some(-1)),
            (&[0; 40], Some(0)),
            (&[1; 40], None),
        ] {
            assert_eq!(I256::from_be_slice(bytes), value.map(I256::from));
        }
        // A sign that is not repeated in the bytes that are left.
        let mut bytes = [0xff; 33];
        bytes[0] = 0;
        assert_eq!(I256::from_be_slice(&bytes), None);
    }

    #[test]
    fn order_is_numeric() {
        let sorted = [
            MIN,
            I256::from_parts(-1, 0),
            I256::from(-1),
            I256::from(0),
            I256::from(1),
            I256::from_parts(0, u128::MAX),
            I256::from_parts(1, 0),
            MAX,
        ];
        assert!(sorted.is_sorted());
    }

    #[test]
    fn narrowing_keeps_the_value_or_fails() {
        for value in [0, 1, -1, i128::MAX, i128::MIN] {
            assert_eq!(i128::try_from(I256::from(value)), Ok(value));
        }
        for value in [MIN, MAX, I256::from_parts(0, u128::MAX)] {
            assert!(i128::try_from(value).is_err());
        }
    }
}
