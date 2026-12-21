//! UUIDs as text.

/// The text of a UUID: 32 lowercase hexadecimal digits in five groups.
///
/// The first byte of the UUID is the highest byte of `value`.
pub fn format_uuid(value: u128) -> String {
    let hex = format!("{value:032x}");
    [
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    ]
    .join("-")
}

/// Read a UUID with the usual hyphens or with none, in upper or lower case.
pub fn parse_uuid(text: &str) -> Option<u128> {
    let bytes = text.as_bytes();
    let hyphens = match bytes.len() {
        36 => true,
        32 => false,
        _ => return None,
    };
    let mut value = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if hyphens && matches!(i, 8 | 13 | 18 | 23) {
            if b != b'-' {
                return None;
            }
        } else {
            value = value << 4 | u128::from(char::from(b).to_digit(16)?);
        }
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_round_trips() {
        let text = "0198c3a4-5e6f-7abc-8def-0123456789ab";
        let value = 0x0198_c3a4_5e6f_7abc_8def_0123_4567_89ab;
        assert_eq!(format_uuid(value), text);
        assert_eq!(parse_uuid(text), Some(value));
        assert_eq!(parse_uuid(&text.to_uppercase()), Some(value));
        assert_eq!(parse_uuid(&text.replace('-', "")), Some(value));
        assert_eq!(parse_uuid(&format_uuid(0)), Some(0));
        for text in [
            "",
            "0198c3a4-5e6f-7abc-8def-0123456789a",
            "0198c3a4-5e6f-7abc-8def-0123456789ag",
            "0198c3a45-e6f-7abc-8def-0123456789ab",
            "+198c3a45e6f7abc8def0123456789ab",
        ] {
            assert_eq!(parse_uuid(text), None, "{text}");
        }
    }
}
