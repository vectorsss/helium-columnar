//! Decimals, dates and times as text, for CSV and JSON.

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

/// Render an `i64` millis-since-epoch as a UTC ISO 8601 timestamp string.
///
/// Renders as `YYYY-MM-DDTHH:MM:SS` or `YYYY-MM-DDTHH:MM:SS.mmm` when the
/// fractional-seconds part is non-zero.  For sub-millisecond units the caller
/// is responsible for passing the correct millisecond count.
pub(crate) fn format_datetime(millis: i64) -> String {
    let total_secs = millis.div_euclid(1000);
    let ms = millis.rem_euclid(1000) as u32;
    let days = total_secs.div_euclid(86400);
    let time_secs = total_secs.rem_euclid(86400) as u32;
    let hh = time_secs / 3600;
    let mm = (time_secs % 3600) / 60;
    let ss = time_secs % 60;
    let date = days_to_date_string(days);
    if ms == 0 {
        format!("{date}T{hh:02}:{mm:02}:{ss:02}Z")
    } else {
        format!("{date}T{hh:02}:{mm:02}:{ss:02}.{ms:03}Z")
    }
}

/// Convert a count of days since 1970-01-01 (proleptic Gregorian) to
/// an ISO 8601 `YYYY-MM-DD` string.  Handles negative days (dates before
/// 1970).
fn days_to_date_string(days: i64) -> String {
    // Algorithm: Julian Day Number → civil date.
    // The Julian Day Number for 1970-01-01 is 2440588.
    let jdn = days + 2_440_588;
    // Richards' algorithm (from Wikipedia "Julian day"):
    let f = jdn + 1401 + (((4 * jdn + 274_277) / 146_097) * 3) / 4 - 38;
    let e = 4 * f + 3;
    let g = (e % 1461) / 4;
    let h = 5 * g + 2;
    let day = (h % 153) / 5 + 1;
    let month = (h / 153 + 2) % 12 + 1;
    let year = e / 1461 - 4716 + (14 - month) / 12;
    format!("{year:04}-{month:02}-{day:02}")
}
