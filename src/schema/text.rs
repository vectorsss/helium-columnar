//! Dates and times as text, for CSV and JSON.

use crate::TimeUnit;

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
    let (per_second, digits) = ticks(unit);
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

/// Render a time of day or a duration as `HH:MM:SS`, with fractional digits like
/// [`format_datetime`].
///
/// Durations may have a minus sign and more than two digits for the hours.
pub(crate) fn format_time(value: i64, unit: TimeUnit) -> String {
    let (per_second, digits) = ticks(unit);
    let sign = if value < 0 { "-" } else { "" };
    let value = value.unsigned_abs();
    let (seconds, fraction) = (value / per_second as u64, value % per_second as u64);
    let (hh, mm, ss) = (seconds / 3600, seconds % 3600 / 60, seconds % 60);
    if fraction == 0 {
        format!("{sign}{hh:02}:{mm:02}:{ss:02}")
    } else {
        format!("{sign}{hh:02}:{mm:02}:{ss:02}.{fraction:0digits$}")
    }
}

/// How many `unit`s a second has, and with how many decimal digits.
fn ticks(unit: TimeUnit) -> (i64, usize) {
    match unit {
        TimeUnit::Seconds => (1, 0),
        TimeUnit::Millis => (1_000, 3),
        TimeUnit::Micros => (1_000_000, 6),
        TimeUnit::Nanos => (1_000_000_000, 9),
    }
}

/// Whether `text` is a UUID in the form in which UUIDs are exported, so that
/// storing it as a UUID keeps it unchanged.
pub(crate) fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && !text.bytes().any(|b| b.is_ascii_uppercase())
        && crate::parse_uuid(text).is_some()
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
    fn times_and_durations_follow_their_unit() {
        for (value, unit, want) in [
            (0, TimeUnit::Seconds, "00:00:00"),
            (86_399, TimeUnit::Seconds, "23:59:59"),
            (3_723_004, TimeUnit::Millis, "01:02:03.004"),
            (3_723_000_000, TimeUnit::Micros, "01:02:03"),
            (-1, TimeUnit::Nanos, "-00:00:00.000000001"),
            (360_000, TimeUnit::Seconds, "100:00:00"),
            (i64::MIN, TimeUnit::Seconds, "-2562047788015215:30:08"),
        ] {
            assert_eq!(format_time(value, unit), want);
        }
    }

    #[test]
    fn only_exported_forms_are_uuids() {
        let text = "0198c3a4-5e6f-7abc-8def-0123456789ab";
        assert!(is_uuid(text));
        assert!(!is_uuid(&text.to_uppercase()));
        assert!(!is_uuid(&text.replace('-', "")));
        assert!(!is_uuid(&text.replace('-', "0")));
    }
}
