//! Decimals, dates and times as text, for CSV and JSON.

use crate::TimeUnit;

/// Render an `i128` decimal value as a fixed-point string.
///
/// `scale` is the number of fractional digits.  If `scale == 0`, renders as an
/// integer.  The decimal point is inserted at the correct position.
pub(crate) fn format_decimal128(value: i128, scale: u8) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let neg = value < 0;
    let mag = value.unsigned_abs(); // u128
    let s = mag.to_string();
    let scale = scale as usize;
    let result = if s.len() <= scale {
        // Pad with leading zeros
        let zeros = scale - s.len();
        format!("0.{}{s}", "0".repeat(zeros))
    } else {
        let (int_part, frac_part) = s.split_at(s.len() - scale);
        format!("{int_part}.{frac_part}")
    };
    if neg { format!("-{result}") } else { result }
}

/// Render an `i32` days-since-epoch value as ISO 8601 `YYYY-MM-DD`.
///
/// Uses the proleptic Gregorian calendar formula (no external deps).
pub(crate) fn format_date32(days: i32) -> String {
    days_to_date_string(days as i64)
}

/// Render an `i64` millis-since-epoch value as ISO 8601 `YYYY-MM-DD`.
pub(crate) fn format_date64(millis: i64) -> String {
    let days = millis.div_euclid(86_400_000);
    days_to_date_string(days)
}

/// Render an `i64` count of `unit`s since the epoch as a UTC ISO 8601 timestamp.
///
/// `YYYY-MM-DDTHH:MM:SSZ`, with all the unit's fractional digits (3, 6 or 9)
/// after the seconds when they are not all zero.
pub(crate) fn format_datetime(value: i64, unit: TimeUnit) -> String {
    let (per_second, digits) = match unit {
        TimeUnit::Seconds => (1, 0),
        TimeUnit::Millis => (1_000, 3),
        TimeUnit::Micros => (1_000_000, 6),
        TimeUnit::Nanos => (1_000_000_000, 9),
    };
    let seconds = value.div_euclid(per_second);
    let fraction = value.rem_euclid(per_second);
    let date = days_to_date_string(seconds.div_euclid(86_400));
    let time = seconds.rem_euclid(86_400);
    let (hh, mm, ss) = (time / 3600, time % 3600 / 60, time % 60);
    if fraction == 0 {
        format!("{date}T{hh:02}:{mm:02}:{ss:02}Z")
    } else {
        format!("{date}T{hh:02}:{mm:02}:{ss:02}.{fraction:0digits$}Z")
    }
}

/// Convert a count of days since 1970-01-01 (proleptic Gregorian) to
/// an ISO 8601 `YYYY-MM-DD` string.  Handles negative days (dates before
/// 1970).
fn days_to_date_string(days: i64) -> String {
    // Days since 0000-03-01, with the leap day at the end of each year, split
    // into eras of 400 years.
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let m = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datetimes_follow_their_unit() {
        let day = 1_714_521_600; // 2024-05-01
        for (value, unit, want) in [
            (day, TimeUnit::Seconds, "2024-05-01T00:00:00Z"),
            (
                day * 1_000 + 7,
                TimeUnit::Millis,
                "2024-05-01T00:00:00.007Z",
            ),
            (
                day * 1_000_000 + 7,
                TimeUnit::Micros,
                "2024-05-01T00:00:00.000007Z",
            ),
            (
                day * 1_000_000_000 + 7,
                TimeUnit::Nanos,
                "2024-05-01T00:00:00.000000007Z",
            ),
            (-1, TimeUnit::Seconds, "1969-12-31T23:59:59Z"),
            (-1, TimeUnit::Micros, "1969-12-31T23:59:59.999999Z"),
            (i64::MIN, TimeUnit::Nanos, "1677-09-21T00:12:43.145224192Z"),
            (i64::MAX, TimeUnit::Nanos, "2262-04-11T23:47:16.854775807Z"),
        ] {
            assert_eq!(format_datetime(value, unit), want);
        }
    }

    #[test]
    fn decimals_follow_their_scale() {
        for (value, scale, want) in [
            (1234, 2, "12.34"),
            (-5, 2, "-0.05"),
            (0, 3, "0.000"),
            (1234, 0, "1234"),
            (-100, 2, "-1.00"),
        ] {
            assert_eq!(format_decimal128(value, scale), want);
        }
    }
}
