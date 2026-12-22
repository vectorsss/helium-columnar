use crate::core::coder::{BlockCoder, Coder, CoderKind, ColumnData, DataType};
use crate::core::error::{HeliumError, Result};

use super::pcodec::Pcodec;
use super::zstd_coder::Zstd;

const ID: &str = "datetime_text";

/// Block compressor for text that is usually dates with times, such as the
/// timestamps in a CSV file.
///
/// It stores the time as an integer, compressed with pco, and gives back the same
/// text, byte for byte. All values of a block must have one format:
///
/// ```text
/// 2023-02-02 17:50:52.832999
/// YYYY-MM-DD HH:MM:SS[.fraction][suffix]
/// ```
///
/// with up to 9 digits in the fraction, after a point or a comma, and the same suffix
/// everywhere, such as `Z` or `+01:00`. Each of the five characters between the numbers
/// can also be another one of `-/.:_`, a space or a `T`, as in `2017.12.14_17.49.58`.
/// Values without a fraction may be mixed with others if no fraction is zero: many
/// programs leave it out then.
///
/// Any other text, and text that zstd makes smaller, is stored with zstd. That costs one
/// byte more than zstd alone. The first byte of a block tells what follows:
///
/// ```text
/// [0] [zstd]
/// [1] [separators: 5 bytes] [point: u8] [digits: u8] [omit zero: u8] [length of suffix: u8]
///     [suffix] [times: pco i64]
/// ```
///
/// The times count units of `10^-digits` seconds since 1970, without regard to any time
/// zone in the suffix.
pub struct DatetimeText {
    times: Pcodec,
    text: Zstd,
}

const TEXT: u8 = 0;
const DATETIMES: u8 = 1;

/// Length of `YYYY-MM-DD HH:MM:SS`.
const SECONDS_LEN: usize = 19;
/// Where the characters between the numbers are.
const SEPARATORS_AT: [usize; 5] = [4, 7, 10, 13, 16];
const SEPARATORS: &[u8] = b"-/.:_ T";
const POINTS: &[u8] = b".,";
const MAX_DIGITS: usize = 9;
const MAX_SUFFIX: usize = 16;

const SECONDS_PER_DAY: i64 = 86_400;
/// Days from 1 March of the year 0 to 1 January 1970.
const EPOCH_DAYS: i64 = 719_468;
const DAYS_PER_ERA: i64 = 146_097;

/// What the values of a block have in common.
#[derive(Clone, Debug, PartialEq)]
struct Format<'a> {
    /// The characters between the numbers.
    separators: [u8; 5],
    /// The character before the fraction.
    point: u8,
    /// Digits of the fraction.
    digits: usize,
    /// A fraction of zero is left out, with its point.
    omit_zero: bool,
    suffix: &'a [u8],
}

impl DatetimeText {
    /// Create the coder.
    pub fn new() -> Result<Self> {
        Ok(Self {
            times: Pcodec::new(DataType::I64, None)?,
            text: Zstd::default(),
        })
    }

    fn encode_datetimes(&self, src: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some((format, times)) = parse(src) else {
            return Ok(None);
        };
        let mut out = vec![DATETIMES];
        out.extend_from_slice(&format.separators);
        out.extend_from_slice(&[
            format.point,
            format.digits as u8,
            u8::from(format.omit_zero),
            format.suffix.len() as u8,
        ]);
        out.extend_from_slice(format.suffix);
        out.extend(bytes(self.times.encode_block(&ColumnData::I64(times))?)?);
        Ok(Some(out))
    }

    fn decode_datetimes(&self, src: &[u8]) -> Result<Vec<u8>> {
        let truncated = || corrupted("truncated block");
        let (&separators, rest) = src.split_first_chunk().ok_or_else(truncated)?;
        let (&[point, digits, omit_zero, suffix_len], rest) =
            rest.split_first_chunk().ok_or_else(truncated)?;
        let (suffix, times) = rest
            .split_at_checked(usize::from(suffix_len))
            .ok_or_else(truncated)?;
        let format = Format {
            separators,
            point,
            digits: usize::from(digits),
            omit_zero: omit_zero != 0,
            suffix,
        };
        if format.digits > MAX_DIGITS {
            return Err(corrupted("too many digits in the fraction"));
        }
        let ColumnData::I64(times) = self
            .times
            .decode_block(&ColumnData::Bytes(times.to_vec()))?
        else {
            return Err(corrupted("unexpected type"));
        };
        let ticks = ticks_per_second(format.digits);
        let mut out =
            Vec::with_capacity(times.len() * (SECONDS_LEN + 1 + format.digits + suffix.len()));
        for time in times {
            write(&mut out, &format, ticks, time)
                .ok_or_else(|| corrupted("a year with more than four digits"))?;
        }
        Ok(out)
    }
}

/// Whether [`DatetimeText`] is worth trying on `src`: it starts with a datetime.
pub(crate) fn starts_with_datetime(src: &[u8]) -> bool {
    separators(src).is_some_and(|separators| parse_seconds(src, separators).is_some())
}

/// The characters between the numbers of the datetime that `src` starts with, if it does.
fn separators(src: &[u8]) -> Option<[u8; 5]> {
    let text = src.first_chunk::<SECONDS_LEN>()?;
    let separators = SEPARATORS_AT.map(|at| text[at]);
    separators
        .iter()
        .all(|b| SEPARATORS.contains(b))
        .then_some(separators)
}

/// The format and the times of `src`, which holds the values without anything between
/// them. `None` if they are not all datetimes of one format.
fn parse(src: &[u8]) -> Option<(Format<'_>, Vec<i64>)> {
    let mut format = detect(src)?;
    let ticks = ticks_per_second(format.digits);
    let mut times = Vec::with_capacity(src.len() / SECONDS_LEN);
    let mut omitted = false;
    let mut zeros = false;
    let mut rest = src;
    while !rest.is_empty() {
        let (seconds, tail) = parse_seconds(rest, format.separators)?;
        rest = tail;
        let mut fraction = 0;
        if format.digits > 0 {
            if let Some(tail) = rest.strip_prefix(&[format.point]) {
                let (digits, tail) = tail.split_at_checked(format.digits)?;
                fraction = number(digits)?;
                zeros |= fraction == 0;
                rest = tail;
            } else {
                omitted = true;
            }
        }
        rest = rest.strip_prefix(format.suffix)?;
        times.push(seconds.checked_mul(ticks)?.checked_add(fraction)?);
    }
    format.omit_zero = omitted;
    // Zeros must be all written or all left out: the times do not tell them apart.
    (!(omitted && zeros)).then_some((format, times))
}

/// The format of the first value, with the fraction of the first value that has one.
fn detect(src: &[u8]) -> Option<Format<'_>> {
    let separators = separators(src)?;
    let mut rest = src;
    let mut suffix = None;
    while !rest.is_empty() {
        let (_, tail) = parse_seconds(rest, separators)?;
        // The value ends where the text ends or the next value starts.
        let end = (0..=1 + MAX_DIGITS + MAX_SUFFIX).find(|&end| {
            tail.get(end..)
                .is_some_and(|next| next.is_empty() || parse_seconds(next, separators).is_some())
        })?;
        let (value, next) = tail.split_at(end);
        if let Some((&point, fraction)) = value.split_first()
            && POINTS.contains(&point)
        {
            let digits = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
            return (1..=MAX_DIGITS).contains(&digits).then(|| Format {
                separators,
                point,
                digits,
                omit_zero: false,
                suffix: &fraction[digits..],
            });
        }
        if *suffix.get_or_insert(value) != value {
            return None;
        }
        rest = next;
    }
    Some(Format {
        separators,
        point: POINTS[0],
        digits: 0,
        omit_zero: false,
        suffix: suffix?,
    })
}

/// Seconds since 1970 of the `YYYY-MM-DD HH:MM:SS` that `src` starts with, and the rest.
fn parse_seconds(src: &[u8], separators: [u8; 5]) -> Option<(i64, &[u8])> {
    let (text, rest) = src.split_first_chunk::<SECONDS_LEN>()?;
    if SEPARATORS_AT.map(|at| text[at]) != separators {
        return None;
    }
    let (year, month, day) = (
        number(&text[..4])?,
        number(&text[5..7])?,
        number(&text[8..10])?,
    );
    let (hour, minute, second) = (
        number(&text[11..13])?,
        number(&text[14..16])?,
        number(&text[17..])?,
    );
    if !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let days = days_from_date(year, month, day);
    // Days that the month does not have come back as a day of the next one.
    if date_from_days(days) != (year, month, day) {
        return None;
    }
    Some((
        days * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second,
        rest,
    ))
}

fn number(digits: &[u8]) -> Option<i64> {
    digits.iter().try_fold(0, |n, b| {
        b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0'))
    })
}

/// Days since 1970 of a date of the proleptic Gregorian calendar.
pub(crate) fn days_from_date(year: i64, month: i64, day: i64) -> i64 {
    // Years start in March here, so that the leap day is the last one.
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * DAYS_PER_ERA + day_of_era - EPOCH_DAYS
}

/// The inverse of [`days_from_date`]: year, month and day.
fn date_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + EPOCH_DAYS;
    let era = days.div_euclid(DAYS_PER_ERA);
    let day_of_era = days.rem_euclid(DAYS_PER_ERA);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let m = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    (year, month, day)
}

fn ticks_per_second(digits: usize) -> i64 {
    (0..digits).fold(1, |ticks, _| ticks * 10)
}

/// Append the text of `time`. `None` if its year does not have four digits.
fn write(out: &mut Vec<u8>, format: &Format<'_>, ticks: i64, time: i64) -> Option<()> {
    let seconds = time.div_euclid(ticks);
    let fraction = time.rem_euclid(ticks);
    let (year, month, day) = date_from_days(seconds.div_euclid(SECONDS_PER_DAY));
    if !(0..=9999).contains(&year) {
        return None;
    }
    let time = seconds.rem_euclid(SECONDS_PER_DAY);
    let mut text = *b"0000-00-00 00:00:00";
    for (at, separator) in SEPARATORS_AT.into_iter().zip(format.separators) {
        text[at] = separator;
    }
    write_digits(&mut text[..4], year);
    write_digits(&mut text[5..7], month);
    write_digits(&mut text[8..10], day);
    write_digits(&mut text[11..13], time / 3600);
    write_digits(&mut text[14..16], time % 3600 / 60);
    write_digits(&mut text[17..], time % 60);
    out.extend_from_slice(&text);
    if format.digits > 0 && !(format.omit_zero && fraction == 0) {
        out.push(format.point);
        let start = out.len();
        out.resize(start + format.digits, 0);
        write_digits(&mut out[start..], fraction);
    }
    out.extend_from_slice(format.suffix);
    Some(())
}

/// Fill `out` with the last digits of `n`, which is not negative.
fn write_digits(out: &mut [u8], mut n: i64) {
    for digit in out.iter_mut().rev() {
        *digit = b'0' + (n % 10) as u8;
        n /= 10;
    }
}

fn bytes(data: ColumnData) -> Result<Vec<u8>> {
    match data {
        ColumnData::Bytes(b) => Ok(b),
        _ => Err(not_bytes()),
    }
}

fn not_bytes() -> HeliumError {
    HeliumError::RuntimeType {
        coder: ID.into(),
        expected: DataType::Bytes,
    }
}

fn corrupted(reason: &str) -> HeliumError {
    HeliumError::Corrupted {
        coder: ID.into(),
        reason: reason.into(),
    }
}

impl Coder for DatetimeText {
    fn id(&self) -> &'static str {
        ID
    }
    fn kind(&self) -> CoderKind {
        CoderKind::Block
    }
    fn accepted_input_type(&self) -> DataType {
        DataType::Bytes
    }
    fn produced_output_type(&self) -> DataType {
        DataType::Bytes
    }
}

impl BlockCoder for DatetimeText {
    fn encode_block(&self, input: &ColumnData) -> Result<ColumnData> {
        let ColumnData::Bytes(src) = input else {
            return Err(not_bytes());
        };
        let datetimes = self.encode_datetimes(src)?;
        let text = bytes(self.text.encode_block(input)?)?;
        if let Some(datetimes) = datetimes
            && datetimes.len() <= text.len()
        {
            return Ok(ColumnData::Bytes(datetimes));
        }
        let mut out = Vec::with_capacity(text.len() + 1);
        out.push(TEXT);
        out.extend(text);
        Ok(ColumnData::Bytes(out))
    }

    fn decode_block(&self, input: &ColumnData) -> Result<ColumnData> {
        let ColumnData::Bytes(src) = input else {
            return Err(not_bytes());
        };
        match src.split_first() {
            Some((&TEXT, text)) => self.text.decode_block(&ColumnData::Bytes(text.to_vec())),
            Some((&DATETIMES, block)) => Ok(ColumnData::Bytes(self.decode_datetimes(block)?)),
            _ => Err(corrupted("unknown layout")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(text: &str) -> Vec<u8> {
        let coder = DatetimeText::new().unwrap();
        let input = ColumnData::Bytes(text.as_bytes().to_vec());
        let out = coder.encode_block(&input).unwrap();
        assert_eq!(coder.decode_block(&out).unwrap(), input, "{text}");
        bytes(out).unwrap()
    }

    /// Whether the values are stored as times, which must give back the same text.
    fn as_times(values: &[&str]) -> bool {
        let text = values.concat();
        encoded(&text);
        let coder = DatetimeText::new().unwrap();
        let Some(block) = coder.encode_datetimes(text.as_bytes()).unwrap() else {
            return false;
        };
        let decoded = coder.decode_datetimes(&block[1..]).unwrap();
        assert_eq!(decoded, text.as_bytes(), "{text}");
        true
    }

    #[test]
    fn common_formats_are_times() {
        for suffix in ["", "Z", "+01:00", "-0530", " UTC", " +0000 UTC"] {
            for separator in [" ", "T"] {
                for fraction in ["", ".5", ".832", ".832999", ".000000", ".123456789"] {
                    let values = [
                        format!("2023-02-02{separator}17:50:52{fraction}{suffix}"),
                        format!("1969-12-31{separator}23:59:59{fraction}{suffix}"),
                        format!("2024-02-29{separator}00:00:00{fraction}{suffix}"),
                    ];
                    let values: Vec<&str> = values.iter().map(String::as_str).collect();
                    assert!(as_times(&values), "{values:?}");
                    assert!(as_times(&values[..1]), "{values:?}");
                }
            }
        }
        assert!(as_times(&["0000-01-01 00:00:00", "9999-12-31 23:59:59"]));
    }

    #[test]
    fn other_separators_are_times() {
        for values in [
            ["2017.12.14_17.49.58", "2017.12.14_17.49.59"],
            ["2017/12/14 17:49:58", "2017/12/15 00:00:00"],
            ["2017-12-14 17:49:58,123", "2017-12-14 17:49:58,000"],
            ["2017-12-14_17-49-58", "2017-12-14_17-49-59"],
            ["2017.12.14.17.49.58.5", "2017.12.14.17.49.59.5"],
            ["2017:12:14 17:49:58", "2017:12:14 17:49:59"],
        ] {
            assert!(as_times(&values), "{values:?}");
            assert!(starts_with_datetime(values[0].as_bytes()));
        }
        // Every value must have the same ones.
        for values in [
            ["2017.12.14_17.49.58", "2017.12.14 17.49.58"],
            ["2017-12-14 17:49:58", "2017/12/14 17:49:58"],
            ["2017-12-14 17:49:58,5", "2017-12-14 17:49:58.5"],
            ["2017-12-14x17:49:58", "2017-12-14x17:49:58"],
            ["2017012014017049058", "2017012014017049058"],
        ] {
            assert!(!as_times(&[values[0], values[1], values[0]]), "{values:?}");
        }
    }

    #[test]
    fn a_zero_fraction_can_be_left_out() {
        let (none, some) = ("2023-02-02 17:50:52", "2023-02-02 17:50:52.832999");
        assert!(as_times(&[none, some, none]));
        assert!(as_times(&[some, none]));
        assert!(as_times(&[none, none, some]));
        // Not when others write it.
        assert!(!as_times(&[some, none, "2023-02-02 17:50:52.000000"]));
        let zones = ["2023-02-02T17:50:52Z", "2023-02-02T17:50:52.5Z"];
        assert!(as_times(&zones));
    }

    #[test]
    fn other_text_stays_text() {
        let good = "2023-02-02 17:50:52.832999";
        for other in [
            "NaT",
            "2023-02-02",
            "2023-02-30 17:50:52.832999",
            "2023-02-29 17:50:52.832999",
            "2023-13-02 17:50:52.832999",
            "2023-00-02 17:50:52.832999",
            "2023-02-00 17:50:52.832999",
            "2023-02-02 24:00:00.832999",
            "2023-02-02 17:60:52.832999",
            "2016-12-31 23:59:60.832999",
            "2023-02-02T17:50:52.832999",
            "2023-02-02 17:50:52.83",
            "2023-02-02 17:50:52.8329990",
            "2023-02-02 17:50:52.832999Z",
            "2023-02-02 17:50:52.",
            "2023-02-02 17:50:52.8329:9",
            " 2023-02-02 17:50:52.832999",
            "+023-02-02 17:50:52.832999",
            "é",
        ] {
            for values in [[good, other, good], [other, good, good]] {
                assert!(!as_times(&values), "{values:?}");
            }
        }
        // More than an i64 of nanoseconds can hold.
        assert!(!as_times(&["2300-01-01 00:00:00.123456789"]));
        assert!(!as_times(&[""]));
        assert!(!as_times(&["2023-02-02 17:50:52.1234567891"]));
        assert_eq!(encoded("")[0], TEXT);
        assert_eq!(encoded("hello")[0], TEXT);
    }

    #[test]
    fn every_day_of_the_calendar_survives() {
        let first = days_from_date(0, 1, 1);
        let last = days_from_date(9999, 12, 31);
        assert_eq!(days_from_date(1970, 1, 1), 0);
        assert_eq!(last - first + 1, 3_652_425);
        let mut before = (0, 0, 0);
        for days in first..=last {
            let date = date_from_days(days);
            assert!(date > before);
            assert_eq!(days_from_date(date.0, date.1, date.2), days);
            before = date;
        }
    }

    #[test]
    fn picks_the_smaller_layout() {
        let format = Format {
            separators: *b"-- ::",
            point: b'.',
            digits: 6,
            omit_zero: false,
            suffix: b"",
        };
        let text = |times: &mut dyn Iterator<Item = i64>| {
            let mut out = Vec::new();
            times.for_each(|t| write(&mut out, &format, 1_000_000, t).unwrap());
            String::from_utf8(out).unwrap()
        };
        let start = 1_675_360_252_832_999;
        // Every 0.7 seconds, with some noise.
        let log = text(&mut (0..20_000).map(|i| start + i * 700_000 + i * i * 7919 % 1009));
        let out = encoded(&log);
        assert_eq!(out[0], DATETIMES);
        assert!(out.len() < 20_000 * 2, "{}", out.len());
        // The same 1,000 scattered times again and again.
        let scattered = |i: i64| {
            let x = (i % 1_000 + 1).wrapping_mul(0x5851_f42d_4c95_7f2d);
            start + ((x ^ x >> 29).wrapping_mul(0x2545_f491_4f6c_dd1d) >> 20).abs()
        };
        let cycle = text(&mut (0..10_000).map(scattered));
        assert_eq!(encoded(&cycle)[0], TEXT);
    }

    #[test]
    fn damaged_blocks_are_errors() {
        let coder = DatetimeText::new().unwrap();
        let good = coder
            .encode_datetimes(b"2023-02-02 17:50:52.832999Z")
            .unwrap()
            .unwrap();
        let mut many_digits = good.clone();
        many_digits[7] = 200;
        let mut long_suffix = good.clone();
        long_suffix[9] = 255;
        // The time in units of a second is a year far away.
        let mut far_away = good.clone();
        far_away[7] = 0;
        for bad in [
            &[][..],
            &[9],
            &[TEXT, 1, 2],
            &[DATETIMES, b'-', b'-'],
            &good[..8],
            &many_digits,
            &long_suffix,
            &far_away,
            &good[..good.len() - 2],
        ] {
            assert!(
                coder
                    .decode_block(&ColumnData::Bytes(bad.to_vec()))
                    .is_err(),
                "{bad:?}"
            );
        }
        assert!(coder.encode_block(&ColumnData::I64(vec![1])).is_err());
    }
}
