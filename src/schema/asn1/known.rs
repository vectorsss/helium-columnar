//! Types of 3GPP whose values are bytes in ASN.1, and whose meaning is only described
//! in comments: times and numbers of subscribers and devices.

use crate::coders::days_from_date;
use crate::{ColumnData, DataType, LogicalColumn, LogicalType, TimeUnit};

/// How the bytes of a type are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Known {
    /// `YYMMDDhhmmssShhmm` (TS 32.298): local time and its offset from UTC.
    Time,
    /// Two digits per byte, the first one in the low half (TS 29.002).
    Digits,
    /// A byte with the type of the number, then digits (TS 29.002).
    Address,
    /// The same with an optional second byte for presentation and screening
    /// (TS 24.008).
    DirectoryNumber,
}

impl Known {
    /// The meaning of a type that a module defines as an `OCTET STRING`.
    pub(super) fn named(name: &str) -> Option<Self> {
        Some(match name {
            "TimeStamp" => Self::Time,
            "TBCD-STRING" | "IMSI" | "IMEI" => Self::Digits,
            "AddressString" | "ISDN-AddressString" | "MSISDN" => Self::Address,
            "BCDDirectoryNumber" => Self::DirectoryNumber,
            _ => return None,
        })
    }

    /// The columns of the type, in the order of [`KnownValues::finish`]. The first one
    /// is the value itself.
    pub(super) fn parts(self) -> Vec<(&'static str, LogicalType)> {
        let number = || LogicalType::Primitive {
            data_type: DataType::I64,
        };
        match self {
            Self::Time => vec![
                (
                    "time",
                    LogicalType::Datetime {
                        unit: TimeUnit::Seconds,
                        timezone: Some("UTC".into()),
                    },
                ),
                ("offset", number()),
            ],
            Self::Digits => vec![("digits", LogicalType::Utf8)],
            Self::Address => vec![("digits", LogicalType::Utf8), ("type", number())],
            Self::DirectoryNumber => vec![
                ("digits", LogicalType::Utf8),
                ("type", number()),
                (
                    "presentation",
                    LogicalType::Nullable {
                        inner: Box::new(number()),
                    },
                ),
            ],
        }
    }
}

/// Values under construction.
#[derive(Debug)]
pub(super) struct KnownValues {
    known: Known,
    /// Seconds since 1970 in UTC.
    times: Vec<i64>,
    digits: Vec<String>,
    /// Minutes east of UTC for times, else the byte with the type of the number.
    details: Vec<i64>,
    has_presentation: Vec<bool>,
    presentation: Vec<i64>,
}

impl KnownValues {
    pub(super) fn new(known: Known) -> Self {
        Self {
            known,
            times: Vec::new(),
            digits: Vec::new(),
            details: Vec::new(),
            has_presentation: Vec::new(),
            presentation: Vec::new(),
        }
    }

    pub(super) fn rows(&self) -> usize {
        match self.known {
            Known::Time => self.times.len(),
            _ => self.digits.len(),
        }
    }

    /// Append a value, or nothing if it is not valid.
    pub(super) fn push(&mut self, bytes: &[u8]) -> Result<(), String> {
        match self.known {
            Known::Time => {
                let (time, offset) = time(bytes)?;
                self.times.push(time);
                self.details.push(offset);
            }
            Known::Digits => self.digits.push(digits(bytes)?),
            Known::Address => {
                let (kind, rest) = bytes.split_first().ok_or(NO_TYPE)?;
                // Nature 5 is text in SMS addresses, packed with 7 bits per character.
                if kind >> 4 & 7 == 5 {
                    return Err(format!("the type {kind:#04x} is not that of a number"));
                }
                self.digits.push(digits(rest)?);
                self.details.push(i64::from(*kind));
            }
            Known::DirectoryNumber => {
                let (kind, mut rest) = bytes.split_first().ok_or(NO_TYPE)?;
                // The highest bit says that no second byte follows.
                let mut presentation = None;
                if kind & 0x80 == 0 {
                    let (byte, after) = rest
                        .split_first()
                        .ok_or("the byte for presentation is missing")?;
                    presentation = Some(i64::from(*byte));
                    rest = after;
                }
                self.digits.push(digits(rest)?);
                self.details.push(i64::from(*kind));
                self.has_presentation.push(presentation.is_some());
                self.presentation.extend(presentation);
            }
        }
        Ok(())
    }

    /// The columns of [`Known::parts`].
    pub(super) fn finish(self) -> Vec<(&'static str, LogicalColumn)> {
        let number = |values| LogicalColumn::Primitive(ColumnData::I64(values));
        let digits = LogicalColumn::Utf8(self.digits);
        match self.known {
            Known::Time => vec![
                ("time", LogicalColumn::Datetime { values: self.times }),
                ("offset", number(self.details)),
            ],
            Known::Digits => vec![("digits", digits)],
            Known::Address => vec![("digits", digits), ("type", number(self.details))],
            Known::DirectoryNumber => vec![
                ("digits", digits),
                ("type", number(self.details)),
                (
                    "presentation",
                    LogicalColumn::Nullable {
                        present: self.has_presentation,
                        value: Box::new(number(self.presentation)),
                    },
                ),
            ],
        }
    }
}

const NO_TYPE: &str = "the byte with the type of the number is missing";

/// Digits up to the filler, which only more filler can follow.
fn digits(bytes: &[u8]) -> Result<String, String> {
    let mut text = String::with_capacity(bytes.len() * 2);
    let mut ended = false;
    for half in bytes.iter().flat_map(|b| [b & 0xF, b >> 4]) {
        let digit = match half {
            0xF => {
                ended = true;
                continue;
            }
            _ if ended => return Err("a digit follows the filler".into()),
            0..=9 => char::from(b'0' + half),
            0xA => '*',
            0xB => '#',
            0xC => 'a',
            0xD => 'b',
            _ => 'c',
        };
        text.push(digit);
    }
    Ok(text)
}

/// Seconds since 1970 in UTC, and the offset in minutes.
fn time(bytes: &[u8]) -> Result<(i64, i64), String> {
    let [year, month, day, hour, minute, second, sign, hours, minutes] = bytes else {
        return Err(format!("a time has 9 bytes, not {}", bytes.len()));
    };
    let sign = match sign {
        b'+' => 1,
        b'-' => -1,
        _ => return Err("the offset from UTC has no sign".into()),
    };
    let number = |byte: &u8, what: &str, allowed: std::ops::RangeInclusive<i64>| {
        let (high, low) = (i64::from(byte >> 4), i64::from(byte & 0xF));
        let number = high * 10 + low;
        if high < 10 && low < 10 && allowed.contains(&number) {
            Ok(number)
        } else {
            Err(format!("the {what} {byte:02x} is not valid"))
        }
    };
    let year = 2000 + number(year, "year", 0..=99)?;
    let month = number(month, "month", 1..=12)?;
    let days = match month {
        2 if year % 4 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    let day = number(day, "day", 1..=days)?;
    let hour = number(hour, "hour", 0..=23)?;
    let minute = number(minute, "minute", 0..=59)?;
    let second = number(second, "second", 0..=59)?;
    let offset = number(hours, "hour", 0..=23)? * 60 + number(minutes, "minute", 0..=59)?;
    let offset = sign * offset;
    let local = days_from_date(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second;
    Ok((local - offset * 60, offset))
}
