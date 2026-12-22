//! Records in BER and DER → Helium columns.
#![cfg(feature = "schema-asn1")]

use helium::schema::asn1::{Asn1Modules, BerDecoder};
use helium::{ColumnData, LogicalColumn, Result};

fn modules(tags: &str, body: &str) -> Asn1Modules {
    let mut modules = Asn1Modules::new();
    modules
        .add(&format!("M DEFINITIONS {tags} ::= BEGIN\n{body}\nEND"))
        .unwrap();
    modules
}

fn decoder(tags: &str, body: &str) -> BerDecoder {
    modules(tags, body).ber_decoder("T").unwrap()
}

/// Bytes from hex digits. `80(ABCD)` puts the length of the content before it.
fn hex(text: &str) -> Vec<u8> {
    let mut open = vec![Vec::new()];
    let mut high = None;
    for c in text.chars().filter(|c| !c.is_whitespace()) {
        match c {
            '(' => open.push(Vec::new()),
            ')' => {
                let content = open.pop().unwrap();
                let outer = open.last_mut().unwrap();
                outer.push(u8::try_from(content.len()).unwrap());
                outer.extend(content);
            }
            digit => {
                let digit = u8::try_from(digit.to_digit(16).unwrap()).unwrap();
                match high.take() {
                    None => high = Some(digit),
                    Some(high) => open.last_mut().unwrap().push(high << 4 | digit),
                }
            }
        }
    }
    assert!(open.len() == 1 && high.is_none(), "{text}");
    open.remove(0)
}

/// One row in a short form: `-` is null, `x` starts bytes, `[]` a list, `{}` a struct.
fn show(column: &LogicalColumn, row: usize) -> String {
    let before = |flags: &[bool]| flags[..row].iter().filter(|p| **p).count();
    match column {
        LogicalColumn::Bool(v) => v[row].to_string(),
        LogicalColumn::Primitive(ColumnData::I64(v)) => v[row].to_string(),
        LogicalColumn::Primitive(ColumnData::U64(v)) => v[row].to_string(),
        LogicalColumn::Primitive(ColumnData::F64(v)) => format!("{:?}", v[row]),
        LogicalColumn::Datetime { values } => format!("t{}", values[row]),
        LogicalColumn::Utf8(v) => format!("{:?}", v[row]),
        LogicalColumn::Binary(v) => {
            let digits: String = v[row].iter().map(|b| format!("{b:02x}")).collect();
            format!("x{digits}")
        }
        LogicalColumn::Nullable { present, value } if present[row] => show(value, before(present)),
        LogicalColumn::Nullable { .. } => "-".into(),
        LogicalColumn::List { offsets, values } => {
            let range = offsets[row] as usize..offsets[row + 1] as usize;
            let items: Vec<String> = range.map(|i| show(values, i)).collect();
            format!("[{}]", items.join(" "))
        }
        LogicalColumn::Struct { fields } => {
            let fields: Vec<String> = fields.iter().map(|(_, c)| show(c, row)).collect();
            format!("{{{}}}", fields.join(" "))
        }
        LogicalColumn::Union { tags, variants } => {
            let same: Vec<bool> = tags.iter().map(|t| *t == tags[row]).collect();
            let (name, column) = &variants[usize::from(tags[row])];
            format!("{name}:{}", show(column, before(&same)))
        }
        other => panic!("unexpected {other:?}"),
    }
}

fn read(decoder: &BerDecoder, bytes: &[u8]) -> Result<Vec<String>> {
    let columns = decoder.reader(bytes).next_chunk(0)?.unwrap();
    assert_eq!(columns.len(), decoder.schema().columns.len());
    let rows = columns[0].row_count();
    Ok((0..rows)
        .map(|row| {
            let values: Vec<String> = columns.iter().map(|c| show(c, row)).collect();
            values.join(" ")
        })
        .collect())
}

fn failure(decoder: &BerDecoder, bytes: &str) -> String {
    read(decoder, &hex(bytes)).unwrap_err().to_string()
}

/// The value of the only component `a` of a record, written with its own tag.
fn single(asn1: &str, bytes: &str) -> Result<String> {
    let value = hex(bytes);
    let mut record = vec![0x30, u8::try_from(value.len()).unwrap()];
    record.extend(value);
    let decoder = decoder("", &format!("T ::= SEQUENCE {{ a {asn1} }}"));
    read(&decoder, &record).map(|rows| rows.concat())
}

const RECORDS: &str = "T ::= CHOICE { data [78] Data, voice [79] Voice }
    Data ::= SET {
        id        [0] OCTET STRING,
        address   [1] Address OPTIONAL,
        volumes   [2] SEQUENCE OF Volume OPTIONAL,
        seconds   [3] INTEGER,
        failed    [4] NULL OPTIONAL
    }
    Address ::= CHOICE { v4 [0] OCTET STRING, text [1] IA5String }
    Volume ::= SEQUENCE { up [0] INTEGER, down [1] INTEGER DEFAULT 0 }
    Voice ::= SEQUENCE { number [0] UTF8String, ... }";

/// A data record with every component, a voice record, and a short data record.
const FILE: &str = "
    BF4E( 80(ABCD) A1(80(0A000001)) A2(30(80(05)) 30(80(07) 81(02))) 83(64) )
    BF4F( 80(3432) )
    BF4E( 80(FF) 83(FF7F) )";

fn file() -> Vec<u8> {
    hex(FILE)
}

#[test]
fn records_of_several_types() {
    let decoder = decoder("IMPLICIT TAGS", RECORDS);
    assert_eq!(decoder.schema().columns[0].name, "T");
    let expected = [
        "data:{xabcd v4:x0a000001 [{5 -} {7 2}] 100 false}",
        "voice:{\"42\"}",
        "data:{xff - - -129 false}",
    ];
    assert_eq!(read(&decoder, &file()).unwrap(), expected);
    // Any order in a SET, and zeros between the records.
    let bytes = "0000 BF4E(84() 83(01) 80(FF)) 000000 BF4F(80(3432)) 00";
    assert_eq!(
        read(&decoder, &hex(bytes)).unwrap(),
        ["data:{xff - - 1 true}", "voice:{\"42\"}"]
    );
}

#[test]
fn chunks() {
    let decoder = decoder("IMPLICIT TAGS", RECORDS);
    let bytes = file();
    let mut reader = decoder.reader(&bytes[..]);
    let mut sizes = Vec::new();
    while let Some(columns) = reader.next_chunk(2).unwrap() {
        sizes.push(columns[0].row_count());
    }
    assert_eq!(sizes, [2, 1]);

    let mut reader = decoder.reader(&[][..]);
    assert_eq!(reader.next_chunk(2).unwrap().unwrap()[0].row_count(), 0);
    assert!(reader.next_chunk(2).unwrap().is_none());
}

#[test]
fn values_without_length_and_split_strings() {
    let decoder = decoder("IMPLICIT TAGS", RECORDS);
    let bytes = "BF4E80 A080 04(AB) 2480 04(CD) 04(EF) 0000 0000
        A180 81(41) 0000 A280 3080 80(05) 0000 0000 83(64) 0000
        BF4F80 A080 0C(34) 04(32) 0000 0000";
    assert_eq!(
        read(&decoder, &hex(bytes)).unwrap(),
        [
            "data:{xabcdef text:\"A\" [{5 -}] 100 false}",
            "voice:{\"42\"}"
        ]
    );
}

#[test]
fn tags() {
    let row = |tags: &str, body: &str, bytes: &str| {
        read(&decoder(tags, body), &hex(bytes)).unwrap().join(" | ")
    };
    // EXPLICIT is the default and keeps the tag of the type.
    let body = "T ::= SEQUENCE { a [0] INTEGER, b [1] IMPLICIT INTEGER, c [APPLICATION 2] U }
        U ::= [PRIVATE 3] IMPLICIT INTEGER";
    let bytes = "30(A0(02(01)) 81(02) 62(C3(03)))";
    assert_eq!(row("EXPLICIT TAGS", body, bytes), "1 2 3");
    assert_eq!(row("", body, bytes), "1 2 3");
    let error = failure(&decoder("", body), "30(A0(04(01)) 81(02) 62(C3(03)))");
    assert!(
        error.contains("T.a: expected the tag [UNIVERSAL 2] and found [UNIVERSAL 4]"),
        "{error}"
    );

    // AUTOMATIC numbers the components, those after `...` last. A CHOICE keeps its tags.
    let body = "T ::= SEQUENCE { a INTEGER, ..., x INTEGER, ..., b CHOICE { c NULL, d INTEGER } }";
    let bytes = "30(80(01) 82(03) A1(81(02)))";
    assert_eq!(row("AUTOMATIC TAGS", body, bytes), "1 3 d:2");
    // Not if one component has a tag.
    let body = "T ::= SEQUENCE { a [5] INTEGER, b INTEGER }";
    assert_eq!(row("AUTOMATIC TAGS", body, "30(85(01) 02(02))"), "1 2");
    // Copied components are numbered with the others.
    let body = "T ::= SEQUENCE { a INTEGER, COMPONENTS OF U } U ::= SEQUENCE { b INTEGER }";
    assert_eq!(row("AUTOMATIC TAGS", body, "30(80(01) 81(02))"), "1 2");

    // The position tells components with the same tag apart.
    let body = "T ::= SEQUENCE { a INTEGER, b INTEGER, c BOOLEAN OPTIONAL, d INTEGER OPTIONAL }";
    let bytes = "30(02(01) 02(02)) 30(02(03) 02(04) 02(05))";
    assert_eq!(row("", body, bytes), "1 2 - - | 3 4 - 5");

    // A name instead of a number matters only for decoding.
    let modules = modules(
        "",
        "T ::= SEQUENCE { a [first] INTEGER } first INTEGER ::= 1",
    );
    assert!(modules.schema("T").is_ok());
    let error = modules.ber_decoder("T").unwrap_err().to_string();
    assert!(error.contains("must have a number"), "{error}");
}

#[test]
fn simple_values() {
    for (asn1, bytes, expected) in [
        ("BOOLEAN", "010100", "false"),
        ("BOOLEAN", "010101", "true"),
        ("NULL", "0500", "true"),
        ("INTEGER", "020100", "0"),
        ("INTEGER", "0201FF", "-1"),
        ("INTEGER", "02020080", "128"),
        ("INTEGER", "02087FFFFFFFFFFFFFFF", "9223372036854775807"),
        ("INTEGER", "02088000000000000000", "-9223372036854775808"),
        // More bytes than needed.
        ("INTEGER", "020A00000000000000000005", "5"),
        ("INTEGER", "0209FFFFFFFFFFFFFFFFFE", "-2"),
        (
            "INTEGER (0..18446744073709551615)",
            "020900FFFFFFFFFFFFFFFF",
            "18446744073709551615",
        ),
        (
            "INTEGER (0..99999999999999999999)",
            "0209010000000000000000",
            "x010000000000000000",
        ),
        ("ENUMERATED { a (0) }", "0A0107", "7"),
        ("OCTET STRING", "0400", "x"),
        ("BIT STRING", "03020680", "x0680"),
        ("BIT STRING", "23(03(00AA) 03(0680))", "x06aa80"),
        (
            "OBJECT IDENTIFIER",
            "06(2A864886F70D)",
            "\"1.2.840.113549\"",
        ),
        ("OBJECT IDENTIFIER", "06(883703)", "\"2.999.3\""),
        ("RELATIVE-OID", "0D(883703)", "\"1079.3\""),
        ("UTF8String", "0C02C3A9", "\"é\""),
        ("BMPString", "1E0400E90041", "\"éA\""),
        ("UniversalString", "1C040001F600", "\"😀\""),
        ("GeneralizedTime", "18(323032365A)", "\"2026Z\""),
        ("EXTERNAL", "2803020101", "x020101"),
        ("SEQUENCE { ... }", "3003020101", "x020101"),
        ("ANY", "3003020101", "x3003020101"),
        ("[1] ANY", "A103020101", "x020101"),
        ("REAL", "0900", "0.0"),
        ("REAL", "0903800201", "4.0"),
        ("REAL", "0903C0FF03", "-1.5"),
        // Base 16, scale 3, exponent of two bytes.
        ("REAL", "09(AD000101)", "128.0"),
        ("REAL", "09(81FBCE01)", "5e-324"),
        ("REAL", "09(03 312E354530)", "1.5"),
        ("REAL", "090140", "inf"),
        ("REAL", "090142", "NaN"),
    ] {
        assert_eq!(single(asn1, bytes).unwrap(), expected, "{asn1} {bytes}");
    }
}

#[test]
fn values_that_are_not_valid() {
    for (asn1, bytes, reason) in [
        ("BOOLEAN", "0100", "one byte"),
        ("NULL", "050100", "must be empty"),
        ("INTEGER", "0200", "no bytes"),
        ("INTEGER", "0209008000000000000000", "64 bits"),
        ("INTEGER", "2203020101", "should not have parts"),
        ("INTEGER (0..18446744073709551615)", "0201FF", "64 bits"),
        ("SEQUENCE OF NULL", "1000", "should have parts"),
        ("BIT STRING", "0300", "not valid"),
        ("BIT STRING", "03020880", "not valid"),
        ("BIT STRING", "23(03(0680) 03(00AA))", "only the last part"),
        ("OBJECT IDENTIFIER", "060188", "cut off"),
        ("OBJECT IDENTIFIER", "0600", "cut off"),
        ("UTF8String", "0C01FF", "not valid text"),
        ("BMPString", "1E0141", "not valid text"),
        ("BMPString", "1E02D800", "not valid text"),
        (
            "OCTET STRING",
            "2403020101",
            "part with the tag [UNIVERSAL 2]",
        ),
        ("REAL", "09(B00001)", "not valid"),
        ("REAL", "09(0341)", "not valid"),
        ("[0] INTEGER", "A006020101020102", "should have one part"),
        ("[0] INTEGER", "A000", "should have one part"),
        ("INTEGER", "020501", "longer than what contains it"),
        ("INTEGER", "0280", "without parts has no length"),
        ("INTEGER", "02FF", "a length is not valid"),
        ("INTEGER", "1F9080808000", "number that is too large"),
        ("SEQUENCE OF NULL", "3080", "cut off"),
    ] {
        let error = single(asn1, bytes).unwrap_err().to_string();
        assert!(error.contains(reason), "{asn1} {bytes}: {error}");
        assert!(error.contains("record 1 at byte 0, T"), "{error}");
    }
}

#[test]
fn records_that_do_not_match() {
    let decoder = decoder("IMPLICIT TAGS", RECORDS);
    for (bytes, reason) in [
        // The second record.
        (
            "BF4F0480023432 BF4E03 8001FF",
            "record 2 at byte 7, T.data.seconds: the component is missing",
        ),
        (
            "BF4E09 8001FF 8001FF 830101",
            "T.data.id: the component appears twice",
        ),
        (
            "BF4E09 8001FF 830101 890101",
            "T.data: the type does not define the tag [9]",
        ),
        (
            "BF4F07 80023432 810101",
            "T.voice: the type does not define the tag [1]",
        ),
        (
            "3003020101",
            "T: the type does not define the tag [UNIVERSAL 16]",
        ),
        (
            "BF4E0B 8001FF A103820141 830101",
            "T.data.address: the type does not define the tag [2]",
        ),
        ("BF4E", "the input ends"),
        ("BF4F0480", "the input ends"),
        ("BF4F88FFFFFFFFFFFFFFFF00", "the input ends"),
        ("BF4F89FFFFFFFFFFFFFFFFFF00", "a length is too large"),
        ("BF4F80 80023432", "the input ends"),
    ] {
        let error = failure(&decoder, bytes);
        assert!(error.contains(reason), "{bytes}: {error}");
    }
}

#[test]
fn unknown_values_can_be_skipped() {
    let decoder = decoder("IMPLICIT TAGS", RECORDS).skip_unknown(true);
    let bytes = hex("BF50 03 800101
        BF4E 0E 8001FF A103820141 890101 830101
        BF4F 07 80023432 A90100
        BF50 80 A080 0000 0000");
    let mut reader = decoder.reader(&bytes[..]);
    let columns = reader.next_chunk(0).unwrap().unwrap();
    assert_eq!(show(&columns[0], 0), "data:{xff - - 1 false}");
    assert_eq!(show(&columns[0], 1), "voice:{\"42\"}");
    assert_eq!(columns[0].row_count(), 2);
    let skipped: Vec<(&str, u64)> = reader
        .skipped()
        .iter()
        .map(|(place, count)| (place.as_str(), *count))
        .collect();
    assert_eq!(
        skipped,
        [
            ("T [80]", 2),
            ("T.data [9]", 1),
            ("T.data.address [2]", 1),
            ("T.voice [9]", 1)
        ]
    );

    let error = failure(&decoder, "3003020101 3003020101");
    assert!(error.contains("none of the 2 records is a T"), "{error}");

    // Unknown alternatives leave a list, but not a component that must be there.
    let body = "T ::= SEQUENCE { a SEQUENCE OF U, b [1] U } U ::= CHOICE { c [0] NULL }";
    let decoder = self::decoder("IMPLICIT TAGS", body).skip_unknown(true);
    let rows = read(&decoder, &hex("30(30(80() 81() 80()) A1(80()))")).unwrap();
    assert_eq!(rows, ["[c:true c:true] c:true"]);
    let error = failure(&decoder, "30(30() A1(81()))");
    assert!(error.contains("T.b: a component that cannot"), "{error}");
}

/// Cutting or changing a file anywhere gives rows or an error, never a panic.
#[test]
fn damaged_files_do_not_panic() {
    let bytes = file();
    for skip in [false, true] {
        let decoder = decoder("IMPLICIT TAGS", RECORDS).skip_unknown(skip);
        for at in 0..bytes.len() {
            let _ = read(&decoder, &bytes[..at]);
            for value in 0..=255 {
                let mut changed = bytes.clone();
                changed[at] = value;
                let _ = read(&decoder, &changed);
            }
        }
        // Deep nesting without lengths.
        let _ = read(&decoder, &[0x24, 0x80].repeat(100_000));
        let mut string = hex("BF4F80 A080");
        string.extend([0x24, 0x80].repeat(10_000));
        string.extend([0; 20_004]);
        assert!(read(&decoder, &string).is_err());
    }
}

#[cfg(feature = "cli")]
mod cli {
    use super::{RECORDS, file, hex};
    use assert_cmd::Command;
    use predicates::prelude::PredicateBooleanExt;
    use predicates::str::contains;

    fn helium(dir: &tempfile::TempDir, args: &[&str]) -> assert_cmd::assert::Assert {
        Command::cargo_bin("helium")
            .unwrap()
            .current_dir(dir)
            .args(args)
            .assert()
    }

    #[test]
    fn convert_reads_ber() {
        let dir = tempfile::tempdir().unwrap();
        let text = format!("M DEFINITIONS IMPLICIT TAGS ::= BEGIN {RECORDS} END");
        std::fs::write(dir.path().join("m.asn"), text).unwrap();
        std::fs::write(dir.path().join("in.ber"), file()).unwrap();
        let mut unknown = file();
        unknown.extend(hex("BF5000"));
        std::fs::write(dir.path().join("unknown.dat"), unknown).unwrap();
        std::fs::write(dir.path().join("empty.der"), "").unwrap();

        let lines = |name: &str| {
            helium(&dir, &["convert", name, "-o", "out.json"]).success();
            std::fs::read_to_string(dir.path().join("out.json")).unwrap()
        };
        let read = ["convert", "in.ber", "-o", "out.he", "--asn1", "m.asn"];
        helium(&dir, &read)
            .success()
            .stderr(contains("converting the type T"));
        let rows = lines("out.he");
        assert_eq!(rows.lines().count(), 3);
        assert!(rows.contains(r#""voice":{"number":"42"}"#), "{rows}");
        for more in [["--stripe-rows", "2"], ["--type", "T"]] {
            helium(&dir, &[&read[..], &more[..]].concat()).success();
            assert_eq!(lines("out.he"), rows);
        }
        helium(&dir, &[&read[..], &["--optimize"]].concat()).success();
        assert_eq!(lines("out.he"), rows);

        // With a schema that was made before.
        helium(&dir, &["infer-schema", "m.asn", "--out", "s.json"]).success();
        helium(&dir, &[&read[..], &["--schema", "s.json"]].concat()).success();
        assert_eq!(lines("out.he"), rows);

        let read = ["convert", "unknown.dat", "--from", "ber", "-o", "u.he"];
        let read = [&read[..], &["--asn1", "m.asn"]].concat();
        helium(&dir, &read)
            .failure()
            .stderr(contains("record 4").and(contains("tag [80]")));
        assert!(!dir.path().join("u.he").exists());
        helium(&dir, &[&read[..], &["--skip-unknown"]].concat())
            .success()
            .stderr(contains("T [80] (1 times)"));
        assert_eq!(lines("u.he"), rows);

        let empty = ["convert", "empty.der", "-o", "e.he", "--asn1", "m.asn"];
        helium(&dir, &empty).success();
        assert_eq!(lines("e.he"), "");
    }

    #[test]
    fn convert_splits_kinds_of_records() {
        let dir = tempfile::tempdir().unwrap();
        let text = "M DEFINITIONS IMPLICIT TAGS ::= BEGIN
            T ::= CHOICE { call [0] Call, text [1] IA5String, other [2] Call }
            Call ::= SEQUENCE { id [0] INTEGER, to [1] IA5String OPTIONAL }
            END";
        std::fs::write(dir.path().join("m.asn"), text).unwrap();
        let input: Vec<u8> = (0..5)
            .flat_map(|i| hex(&format!("A0(80(0{i}) 81(41)) 81(4{i})")))
            .collect();
        std::fs::write(dir.path().join("in.ber"), &input).unwrap();
        std::fs::write(dir.path().join("empty.ber"), "").unwrap();
        std::fs::write(dir.path().join("cut.ber"), &input[..input.len() - 1]).unwrap();
        let files = || {
            let mut names: Vec<String> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|f| f.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.contains(".he"))
                .collect();
            names.sort();
            names.join(" ")
        };
        let split = |input: &str, more: &[&str]| {
            let args = ["convert", input, "-o", "o.he", "--asn1", "m.asn", "--split"];
            helium(&dir, &[&args[..], more].concat())
        };

        // Nothing is left behind after an error.
        split("cut.ber", &[])
            .failure()
            .stderr(contains("record 10"));
        split("in.ber", &["--bloom", "nope"])
            .failure()
            .stderr(contains("nope"));
        split("in.ber", &["--type", "Call"])
            .failure()
            .stderr(contains("CHOICE"));
        split("empty.ber", &[])
            .success()
            .stderr(contains("no records"));
        assert_eq!(files(), "");

        for more in [
            &[][..],
            &["--stripe-rows", "2", "--bloom", "to"],
            &["--optimize"],
            &["--catalog", "catalog"],
        ] {
            split("in.ber", more)
                .success()
                .stderr(contains("o.call.he' (5 rows)").and(contains("o.text.he' (5 rows)")));
            assert_eq!(files(), "o.call.he o.text.he");
            for (name, column) in [("call", "id"), ("text", "text")] {
                let input = format!("o.{name}.he");
                let mut args = vec!["convert", input.as_str(), "-o", "out.csv"];
                if more.contains(&"--catalog") {
                    args.extend(more);
                }
                helium(&dir, &args).success();
                let csv = std::fs::read_to_string(dir.path().join("out.csv")).unwrap();
                let expected = match column {
                    "id" => "id,to\n0,A\n1,A\n2,A\n3,A\n4,A\n",
                    _ => "text\n@\nA\nB\nC\nD\n",
                };
                assert_eq!(csv, expected, "{more:?}");
            }
        }
    }

    #[test]
    fn convert_explains_what_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("in.ber"), file()).unwrap();
        std::fs::write(dir.path().join("in.csv"), "a\n1\n").unwrap();
        for (args, reason) in [
            (&["convert", "in.ber", "-o", "o.he"][..], "--asn1"),
            (&["optimize-schema", "in.ber"], "--asn1"),
            (
                &["convert", "in.csv", "-o", "o.he", "--type", "T"],
                "only for BER",
            ),
        ] {
            helium(&dir, args).failure().stderr(contains(reason));
        }
        helium(&dir, &["convert", "in.csv", "-o", "o.he"]).success();
        helium(&dir, &["convert", "o.he", "-o", "o.ber"])
            .failure()
            .stderr(contains("writing BER is not supported"));
    }
}

/// The types as 3GPP TS 29.002 and TS 32.298 define them.
const KNOWN: &str = "
    TimeStamp ::= OCTET STRING (SIZE(9))
    TBCD-STRING ::= OCTET STRING
    IMSI ::= TBCD-STRING (SIZE (3..8))
    AddressString ::= OCTET STRING (SIZE (1..20))
    ISDN-AddressString ::= AddressString (SIZE (1..9))
    MSISDN ::= ISDN-AddressString
    BCDDirectoryNumber ::= OCTET STRING
    CalledNumber ::= BCDDirectoryNumber";

#[test]
fn times_and_numbers() {
    let body = format!(
        "{KNOWN}
         T ::= SET {{
             start [0] TimeStamp,
             stop [1] TimeStamp OPTIONAL,
             imsi [2] IMSI OPTIONAL,
             msisdn [3] MSISDN OPTIONAL,
             called [4] CalledNumber OPTIONAL,
             times [5] SEQUENCE OF TimeStamp OPTIONAL,
             who [6] CHOICE {{ a [0] IMSI, b [1] CalledNumber }} OPTIONAL
         }}"
    );
    let decoder = decoder("IMPLICIT TAGS", &body);
    let names: Vec<&str> = decoder
        .schema()
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let expected = "start start_offset stop stop_offset imsi msisdn msisdn_type \
                    called called_type called_presentation times who";
    assert_eq!(names.join(" "), expected);

    let file = hex("31(80(240501123456 2B0200) 81(240229235959 2D0530)
                       82(64000021436587F9) 83(91 947121436587) 84(21 83 2143F5)
                       A5(04(240501000000 2B0000) 04(000101000000 2B0000))
                       A6(81(81 A1CB))) \
                    31(80(990101000000 2B0000) 84(A1 21FF)) \
                    31(80(990101000000 2B0000) 84(21 80) A6(80(21F3)))");
    assert_eq!(
        read(&decoder, &file).unwrap(),
        [
            "t1714559696 120 t1709270999 -330 \"460000123456789\" \"491712345678\" 145 \
             \"12345\" 33 131 [{t1714521600 0} {t946684800 0}] b:{\"1*#a\" 129 -}",
            "t4070908800 0 - - - - - \"12\" 161 - - -",
            "t4070908800 0 - - - - - \"\" 33 128 - a:\"123\"",
        ]
    );
}

#[test]
fn times_and_numbers_that_are_not_valid() {
    let fail = |asn1: &str, bytes: &str| {
        let body = format!("{KNOWN} T ::= SEQUENCE {{ value [0] {asn1} }}");
        failure(
            &decoder("IMPLICIT TAGS", &body),
            &format!("30(80({bytes}))"),
        )
    };
    for (asn1, bytes, reason) in [
        ("TimeStamp", "", "a time has 9 bytes, not 0"),
        ("TimeStamp", "2405011234562B02", "a time has 9 bytes, not 8"),
        (
            "TimeStamp",
            "240501123456000200",
            "the offset from UTC has no sign",
        ),
        (
            "TimeStamp",
            "2405011234562B2400",
            "the hour 24 is not valid",
        ),
        (
            "TimeStamp",
            "2A05011234562B0200",
            "the year 2a is not valid",
        ),
        (
            "TimeStamp",
            "2413011234562B0200",
            "the month 13 is not valid",
        ),
        ("TimeStamp", "2302291234562B0200", "the day 29 is not valid"),
        (
            "TimeStamp",
            "2405012434562B0200",
            "the hour 24 is not valid",
        ),
        (
            "TimeStamp",
            "2405011260562B0200",
            "the minute 60 is not valid",
        ),
        (
            "TimeStamp",
            "2405011234602B0200",
            "the second 60 is not valid",
        ),
        ("IMSI", "21F365", "a digit follows the filler"),
        (
            "MSISDN",
            "",
            "the byte with the type of the number is missing",
        ),
        ("MSISDN", "D12143", "the type 0xd1 is not that of a number"),
        ("CalledNumber", "21", "the byte for presentation is missing"),
    ] {
        let message = fail(asn1, bytes);
        let expected =
            format!("T.value: not a valid {asn1}: {reason}; --raw {asn1} keeps the bytes");
        assert!(message.contains(&expected), "{message}");
    }
}

#[test]
fn times_and_numbers_as_bytes() {
    let body =
        format!("{KNOWN} T ::= SEQUENCE {{ a [0] AddressString, b [1] MSISDN, c [2] IMSI }}");
    let file = hex("30(80(912143) 81(912143) 82(21F3))");
    for (raw, expected) in [
        (vec!["AddressString"], "x912143 \"1234\" 145 \"123\""),
        (vec!["MSISDN", "IMSI"], "\"1234\" 145 x912143 x21f3"),
        // IMSI is known by its own name too.
        (vec!["TBCD-STRING"], "\"1234\" 145 \"1234\" 145 \"123\""),
    ] {
        let mut modules = modules("IMPLICIT TAGS", &body);
        for name in raw {
            modules.keep_bytes(name).unwrap();
        }
        let decoder = modules.ber_decoder("T").unwrap();
        assert_eq!(read(&decoder, &file).unwrap(), [expected]);
    }
    assert!(modules("", &body).keep_bytes("MSISDM").is_err());

    // The same name for something else has no such meaning.
    let other = "TimeStamp ::= INTEGER IMSI ::= IA5String
                 T ::= SEQUENCE { a [0] TimeStamp, b [1] IMSI }";
    let decoder = decoder("IMPLICIT TAGS", other);
    let row = read(&decoder, &hex("30(80(05) 81(3132))")).unwrap();
    assert_eq!(row, ["5 \"12\""]);
}

#[test]
fn records_by_type() {
    let decoder = decoder(
        "IMPLICIT TAGS",
        "T ::= CHOICE { a [0] SEQUENCE { x [0] INTEGER }, b [1] INTEGER, ...,
                        c [2] SEQUENCE { y [0] CHOICE { z [0] NULL } } }",
    )
    .skip_unknown(true);
    let types: Vec<String> = decoder
        .record_types()
        .iter()
        .map(|(name, schema)| format!("{name} {}", schema.columns[0].name))
        .collect();
    assert_eq!(types, ["a x", "b b", "c y"]);

    let file = hex("A0(80(01)) 81(0A) A0(80(02)) A9(00) A0(80(03)) A2(A0(80())) 81(0B)");
    let chunks = |rows| {
        let mut reader = decoder.reader(&file[..]);
        let mut chunks = Vec::new();
        while let Some((kind, columns)) = reader.next_chunk_of_one_type(rows).unwrap() {
            assert_eq!(columns.len(), decoder.record_types()[kind].1.columns.len());
            let column = &columns[0];
            let rows: Vec<String> = (0..column.row_count()).map(|r| show(column, r)).collect();
            chunks.push(format!(
                "{} {}",
                decoder.record_types()[kind].0,
                rows.join(",")
            ));
        }
        assert_eq!(reader.skipped().values().sum::<u64>(), 1);
        chunks.join("; ")
    };
    assert_eq!(chunks(0), "a 1,2,3; b 10,11; c z:true");
    assert_eq!(chunks(2), "a 1,2; b 10,11; a 3; c z:true");
    assert_eq!(chunks(1), "a 1; b 10; a 2; a 3; c z:true; b 11");

    let single = sequence();
    assert!(single.record_types().is_empty());
    assert!(single.reader(&[][..]).next_chunk_of_one_type(0).is_err());
}

fn sequence() -> BerDecoder {
    decoder("", "T ::= SEQUENCE { a INTEGER }")
}

/// A file of TS 32.297: its header, and a header before every record.
fn cdr_file(count: u32, lost: u8, releases: &str, extensions: &str, records: &[&str]) -> Vec<u8> {
    let extensions = hex(extensions);
    let mut body = Vec::new();
    for record in records {
        body.extend(hex(record));
    }
    let len = 48 + extensions.len();
    let mut file = u32::try_from(len + body.len())
        .unwrap()
        .to_be_bytes()
        .to_vec();
    file.extend(u32::try_from(len).unwrap().to_be_bytes());
    file.extend(hex(releases));
    file.extend([0x4E; 8]);
    file.extend(count.to_be_bytes());
    file.extend([0; 25]);
    file.push(lost);
    file.extend(extensions);
    file.extend(body);
    file
}

fn read_with_warnings(bytes: &[u8]) -> (Vec<String>, Vec<String>) {
    let decoder = decoder("", "T ::= SEQUENCE { a INTEGER }");
    let mut reader = decoder.reader(bytes);
    let mut rows = Vec::new();
    while let Some(columns) = reader.next_chunk(2).unwrap() {
        rows.extend((0..columns[0].row_count()).map(|row| show(&columns[0], row)));
    }
    (rows, reader.warnings().to_vec())
}

#[test]
fn files_with_headers() {
    let one = "0005 6020 30(02(01))";
    // A release after Rel-9 has one more byte.
    let two = "0005 E020 06 30(02(02))";
    for (releases, extensions) in [
        ("6060", "0000 0000"),
        // Without a private extension, its length can be left out.
        ("6060", "0000"),
        ("6060", "0003 AABBCC 0002 DDEE"),
        ("E060", "0003 AABBCC 0002 DDEE 06"),
        ("E0E0", "0000 0001 DD 06 05"),
        ("E0E0", "0000 06 05"),
    ] {
        let file = cdr_file(2, 0, releases, extensions, &[one, two]);
        let expected = (vec!["1".to_string(), "2".to_string()], vec![]);
        assert_eq!(
            read_with_warnings(&file),
            expected,
            "{releases} {extensions}"
        );

        // Several files, one of them empty, and zeros at the end.
        let mut files = file.clone();
        files.extend(cdr_file(0, 0, "0000", "0000 0000", &[]));
        files.extend(&file);
        files.extend([0; 7]);
        let (rows, warnings) = read_with_warnings(&files);
        assert_eq!((rows.join(" "), warnings.len()), ("1 2 1 2".into(), 0));
    }
    let empty = cdr_file(0, 0, "0000", "0000 0000", &[]);
    assert_eq!(read_with_warnings(&empty), (vec![], vec![]));
}

#[test]
fn file_headers_that_report_missing_records() {
    let one = "0005 6020 30(02(01))";
    let mut files = cdr_file(3, 0, "6060", "0000 0000", &[one]);
    files.extend(cdr_file(1, 0x84, "6060", "0000 0000", &[one]));
    files.extend(cdr_file(1, 0x04, "6060", "0000 0000", &[one]));
    files.extend(cdr_file(1, 0x80, "6060", "0000 0000", &[one]));
    files.extend(cdr_file(0, 0x7F, "6060", "0000 0000", &[one]));
    let (rows, warnings) = read_with_warnings(&files);
    assert_eq!(rows.len(), 5);
    let expected = [
        "gives 3 records, but the file has 1",
        "byte 61 says that 4 records were lost",
        "byte 122 says that 4 or more records were lost",
        "byte 183 says that an unknown number of records were lost",
        "byte 244 says that 127 or more records were lost",
        "gives 0 records, but the file has 1",
    ];
    assert_eq!(warnings.len(), expected.len(), "{warnings:?}");
    for (warning, expected) in warnings.iter().zip(expected) {
        assert!(warning.contains(expected), "{warning}");
    }
}

#[test]
fn files_with_headers_that_are_not_valid() {
    let decoder = decoder("", "T ::= SEQUENCE { a INTEGER }");
    for (record, reason) in [
        ("0005 6040 30(02(01))", "encoded with PER"),
        ("0005 6060 30(02(01))", "encoded with PER"),
        ("0005 6080 30(02(01))", "encoded with XER"),
        (
            "0006 6020 30(02(01))",
            "the input ends before the record does",
        ),
        ("0006 6020 30(02(01)) FF", "does not have the length"),
        (
            "0004 6020 30(02(01))",
            "a value is longer than what contains it",
        ),
        ("0000 6020", "does not have the length"),
        ("0005 60", "the input ends before the record does"),
    ] {
        let file = cdr_file(1, 0, "6060", "0000 0000", &[record]);
        let message = match decoder.reader(&file[..]).next_chunk(0) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("{record} was read"),
        };
        assert!(message.contains(reason), "{record}: {message}");
    }
}

#[test]
fn records_that_resemble_a_file_header() {
    // The second length is that of a header, but the lengths inside do not fit.
    let decoder = decoder("IMPLICIT TAGS", "T ::= [0] SEQUENCE { a [0] INTEGER }");
    let mut file = Vec::new();
    for _ in 0..300 {
        file.extend(hex("A0(80(0000))"));
    }
    assert_eq!(read(&decoder, &file).unwrap().len(), 300);
    // Shorter than a header.
    assert_eq!(read(&decoder, &file[..12]).unwrap().len(), 2);
}
