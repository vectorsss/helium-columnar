//! ASN.1 modules → Helium schemas.
#![cfg(feature = "schema-asn1")]

use helium::schema::asn1::Asn1Modules;
use helium::{DataType, LogicalType, Schema};

/// A short form of a type: `?` is nullable, `[]` a list, `{}` a struct, `<>` a union.
fn show(t: &LogicalType) -> String {
    match t {
        LogicalType::Primitive { data_type } => match data_type {
            DataType::I64 => "i64".into(),
            DataType::U64 => "u64".into(),
            DataType::F64 => "f64".into(),
            other => panic!("unexpected {other:?}"),
        },
        LogicalType::Bool => "bool".into(),
        LogicalType::Utf8 => "utf8".into(),
        LogicalType::Binary => "binary".into(),
        LogicalType::Nullable { inner } => format!("{}?", show(inner)),
        LogicalType::List { inner } => format!("[{}]", show(inner)),
        LogicalType::Struct { fields } => {
            let fields: Vec<String> = fields
                .iter()
                .map(|f| format!("{}:{}", f.name, show(&f.logical_type)))
                .collect();
            format!("{{{}}}", fields.join(" "))
        }
        LogicalType::Union { variants } => {
            let variants: Vec<String> = variants
                .iter()
                .map(|(name, t)| format!("{name}:{}", show(t)))
                .collect();
            format!("<{}>", variants.join(" "))
        }
        other => panic!("unexpected {other:?}"),
    }
}

fn show_schema(schema: &Schema) -> String {
    let columns: Vec<String> = schema
        .columns
        .iter()
        .map(|c| format!("{}:{}", c.name, show(&c.logical_type)))
        .collect();
    columns.join(" ")
}

fn modules(texts: &[&str]) -> Asn1Modules {
    let mut modules = Asn1Modules::new();
    for text in texts {
        modules.add(text).unwrap();
    }
    modules
}

fn module(body: &str) -> Asn1Modules {
    modules(&[&format!(
        "M DEFINITIONS IMPLICIT TAGS ::= BEGIN\n{body}\nEND"
    )])
}

/// The type `T` of a module with `body`.
fn convert(body: &str) -> String {
    show(&module(body).logical_type("T").unwrap())
}

fn failure(body: &str) -> String {
    module(body).logical_type("T").unwrap_err().to_string()
}

const TYPES: &str = "Types {itu-t (0) test (1)} DEFINITIONS IMPLICIT TAGS ::= BEGIN
    IMPORTS Digits FROM Common {itu-t (0) common (2)};
    -- A comment -- Address ::= CHOICE { v4 [0] OCTET STRING (SIZE(4)), text [1] IA5String }
    Subscriber ::= Digits
    END";
const COMMON: &str = "Common DEFINITIONS ::= BEGIN Digits ::= OCTET STRING (SIZE(3..8)) END";
const RECORDS: &str = "Records DEFINITIONS IMPLICIT TAGS ::=
BEGIN
EXPORTS ALL;
IMPORTS Address, Subscriber FROM Types {itu-t (0) test (1)}
    Digits FROM Common;
File ::= CHOICE { data [78] DataRecord, voice [79] VoiceRecord }
DataRecord ::= SET
{
    subscriber  [3] Subscriber OPTIONAL,  -- who
    gateway     [4] Address,
    nodes       [6] SEQUENCE OF Address,
    volumes     [12] SEQUENCE OF Volume OPTIONAL,
    duration    [14] INTEGER,
    cause       [15] Cause,
    signalling  [25] NULL OPTIONAL
}
VoiceRecord ::= SET { number [0] Digits }
Volume ::= SEQUENCE { up [3] INTEGER OPTIONAL, dynamic [4] BOOLEAN DEFAULT FALSE }
Cause ::= INTEGER { normal (0), abnormal (4) }
END";

#[test]
fn a_record_becomes_a_schema() {
    let modules = modules(&[RECORDS, TYPES, COMMON]);
    let schema = modules.schema("DataRecord").unwrap();
    assert_eq!(
        show_schema(&schema),
        "subscriber:binary? gateway:<v4:binary text:utf8> nodes:[<v4:binary text:utf8>] \
         volumes:[{up:i64? dynamic:bool?}]? duration:i64 cause:i64 signalling:bool"
    );
    assert_eq!(schema, modules.schema("Records.DataRecord").unwrap());
    assert_eq!(modules.file_types(), ["File"]);
    // The schema survives JSON, as in a file.
    let json = serde_json::to_string(&schema).unwrap();
    assert_eq!(serde_json::from_str::<Schema>(&json).unwrap(), schema);
}

#[test]
fn missing_and_repeated_modules() {
    let error = modules(&[RECORDS])
        .schema("DataRecord")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("missing: Types (for Address, Subscriber)"),
        "{error}"
    );
    // Only what the type needs has to be there.
    assert!(modules(&[RECORDS, COMMON]).schema("VoiceRecord").is_ok());

    let mut modules = modules(&[RECORDS, RECORDS]);
    let error = modules
        .add("Records DEFINITIONS ::= BEGIN A ::= NULL END")
        .unwrap_err()
        .to_string();
    assert!(error.contains("two different modules"), "{error}");
}

#[test]
fn types_that_can_be_a_schema() {
    let modules = modules(&[RECORDS, TYPES, COMMON]);
    let error = |name| modules.schema(name).unwrap_err().to_string();
    assert!(error("Cause").contains("only a SEQUENCE, SET or CHOICE"));
    assert!(error("Nothing").contains("no module defines"));
    // A CHOICE is one column.
    let m = module("T ::= CHOICE { a NULL, b [0] INTEGER }");
    assert_eq!(show_schema(&m.schema("M.T").unwrap()), "T:<a:bool b:i64>");
    // Through a reference.
    let m = module("T ::= U U ::= SEQUENCE { a NULL }");
    assert_eq!(show_schema(&m.schema("T").unwrap()), "a:bool");
}

#[test]
fn simple_types() {
    for (asn1, expected) in [
        ("BOOLEAN", "bool"),
        ("NULL", "bool"),
        ("REAL", "f64"),
        ("ENUMERATED { a (0), b (1), ... }", "i64"),
        ("BIT STRING { a (0), b (1) } (SIZE(2..8))", "binary"),
        ("[APPLICATION 5] EXPLICIT OCTET STRING", "binary"),
        ("OBJECT IDENTIFIER", "utf8"),
        ("GraphicString", "utf8"),
        ("GeneralizedTime", "utf8"),
        ("TeletexString", "binary"),
        ("ANY", "binary"),
        ("CLASS-X.&Value ({Set}{@id})", "binary"),
        ("SEQUENCE SIZE (1..10) OF INTEGER", "[i64]"),
        ("SET (SIZE(1..10)) OF item [2] BOOLEAN", "[bool]"),
        ("SEQUENCE { ... }", "binary"),
        ("SET {}", "binary"),
    ] {
        assert_eq!(convert(&format!("T ::= {asn1}")), expected, "{asn1}");
    }
}

#[test]
fn integer_ranges() {
    for (range, expected) in [
        ("", "i64"),
        ("(0..255)", "i64"),
        ("(-5 | 7..MAX)", "i64"),
        ("(0..9223372036854775807)", "i64"),
        ("(0..9223372036854775808)", "u64"),
        ("(0..18446744073709551615)", "u64"),
        ("(-1..18446744073709551615)", "binary"),
        ("(0..18446744073709551616)", "binary"),
        (
            "(0..99999999999999999999999999999999999999999999)",
            "binary",
        ),
        ("(0..maximum)", "i64"),
    ] {
        assert_eq!(convert(&format!("T ::= INTEGER {range}")), expected);
        // Also where a named type is used.
        let named = format!("T ::= U {range} U ::= INTEGER");
        assert_eq!(convert(&named), expected, "{range}");
    }
}

#[test]
fn extensions_and_copied_components() {
    assert_eq!(
        convert(
            "T ::= SEQUENCE { a INTEGER, ..., b INTEGER, [[ 2: c NULL, d REAL ]], ..., e REAL }"
        ),
        "{a:i64 b:i64? c:bool d:f64? e:f64}"
    );
    assert_eq!(
        convert(
            "T ::= SEQUENCE { x NULL, COMPONENTS OF U, y REAL }
             U ::= SET { a INTEGER OPTIONAL, ..., b INTEGER }"
        ),
        "{x:bool a:i64? y:f64}"
    );
    // NULL through a reference is still presence only.
    assert_eq!(
        convert("T ::= SEQUENCE { a Flag OPTIONAL } Flag ::= NULL"),
        "{a:bool}"
    );
    assert_eq!(
        convert(
            "T ::= SEQUENCE { a INTEGER DEFAULT 5, b U DEFAULT { x 1, y {2, 3} }, c REAL } U ::= NULL"
        ),
        "{a:i64? b:bool c:f64}"
    );
}

#[test]
fn comments_and_other_definitions() {
    assert_eq!(
        convert(
            "-------
             /* block /* nested */ comment */
             limit INTEGER ::= 5
             -- one -- T ::= SEQUENCE { -- two
                 a [0] INTEGER, --- three ---
                 b [1] Named
             }
             other Named ::= limit
             Named ::= OCTET STRING
             value Named ::= '0F'H
             text IA5String ::= \"a \"\"quote\"\" -- no comment\"
             CLASS-X ::= CLASS { &id INTEGER UNIQUE, &Value } WITH SYNTAX { &id, &Value }
             Set CLASS-X ::= { {1, NULL}, ... }
             OPERATION MACRO ::= BEGIN TYPE NOTATION ::= empty VALUE NOTATION ::= empty END"
        ),
        "{a:i64 b:binary}"
    );
}

#[test]
fn parameters() {
    // Values only change limits.
    assert_eq!(
        convert(
            "T ::= SEQUENCE { a Address {limits} }
             Address {LIMITS : bound} ::= OCTET STRING (SIZE(bound.&min..bound.&max))"
        ),
        "{a:binary}"
    );
    let error = failure("T ::= Box {INTEGER} Box {Item} ::= SEQUENCE { a Item }");
    assert!(error.contains("type parameters"), "{error}");
}

#[test]
fn unsupported_syntax_matters_only_where_it_is_used() {
    let body = "T ::= INTEGER Bad ::= SEQUENCE { a , b } Worse ::= ???";
    assert_eq!(convert(body), "i64");
    let error = module(body).logical_type("Bad").unwrap_err().to_string();
    assert!(
        error.contains("'Bad'") && error.contains("line 2"),
        "{error}"
    );
}

#[test]
fn errors() {
    for (body, reason) in [
        ("T ::= SEQUENCE { a T OPTIONAL }", "recursive"),
        ("T ::= U U ::= T", "recursive"),
        ("T ::= SEQUENCE { COMPONENTS OF T }", "too deep"),
        ("T ::= SEQUENCE { a U }", "neither defines nor imports"),
        ("T ::= NULL T ::= REAL", "twice"),
        ("T ::= a < U", "not a supported type"),
        ("T ::= SEQUENCE { a INTEGER b REAL }", "expected ','"),
        ("T ::= SEQUENCE { a INTEGER", "expected ','"),
        ("T ::= INTEGER (0..5", "not closed"),
        ("T ::= INTEGER , 5", "unexpected text"),
    ] {
        let error = failure(body);
        assert!(error.contains(reason), "{body}: {error}");
    }
    for text in [
        "",
        "-- nothing",
        "M DEFINITIONS ::= BEGIN T ::= NULL",
        "M ::= NULL",
        "M DEFINITIONS ::= BEGIN IMPORTS A FROM B T ::= NULL END",
        "/* open",
        "\"open",
    ] {
        assert!(Asn1Modules::new().add(text).is_err(), "{text}");
    }
}

#[test]
fn hostile_modules_end_with_an_error() {
    // Every level doubles the size.
    let mut body = String::from("T ::= T0\n");
    for i in 0..60 {
        let next = i + 1;
        body.push_str(&format!("T{i} ::= SEQUENCE {{ a T{next}, b T{next} }}\n"));
    }
    body.push_str("T60 ::= NULL");
    assert!(failure(&body).contains("too large"));

    let mut chain = String::from("T ::= T0\n");
    for i in 0..5000 {
        chain.push_str(&format!("T{i} ::= T{}\n", i + 1));
    }
    chain.push_str("T5000 ::= NULL");
    assert!(failure(&chain).contains("too deep"));

    let nested = format!("T ::= {} NULL", "SEQUENCE OF ".repeat(100_000));
    assert!(failure(&nested).contains("too deeply"));
}

/// Cutting or changing a module anywhere gives a result or an error, never a panic.
#[test]
fn damaged_modules_do_not_panic() {
    for at in (0..RECORDS.len()).filter(|i| RECORDS.is_char_boundary(*i)) {
        let mut texts = vec![RECORDS[..at].to_string()];
        for c in ["{", "}", "(", "]", "\"", "--", "::=", "...", "é", ","] {
            texts.push(format!("{}{c}{}", &RECORDS[..at], &RECORDS[at..]));
        }
        for text in texts {
            let mut modules = Asn1Modules::new();
            let _ = modules.add(TYPES);
            let _ = modules.add(&text);
            let _ = modules.schema("DataRecord");
            let _ = modules.file_types();
            let _ = modules.ber_decoder("DataRecord");
        }
    }
}

#[cfg(feature = "cli")]
mod cli {
    use super::{COMMON, RECORDS, TYPES};
    use assert_cmd::Command;
    use predicates::str::contains;

    fn helium(dir: &tempfile::TempDir, args: &[&str]) -> assert_cmd::assert::Assert {
        Command::cargo_bin("helium")
            .unwrap()
            .current_dir(dir)
            .args(args)
            .assert()
    }

    #[test]
    fn infer_schema_reads_asn1() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("more")).unwrap();
        for (name, text) in [
            ("records.asn", RECORDS),
            ("more/types.asn1", TYPES),
            ("more/common.ASN", COMMON),
            ("more/readme.txt", "not a module"),
            ("rows.csv", "a\n1\n"),
        ] {
            std::fs::write(dir.path().join(name), text).unwrap();
        }
        // The only type that no other one uses.
        helium(&dir, &["infer-schema", "records.asn", "--import", "more"])
            .success()
            .stdout(contains("VoiceRecord").not().and(contains("voice")))
            .stderr(contains("converting the type File"));
        helium(&dir, &["infer-schema", "more/common.ASN"])
            .failure()
            .stderr(contains("--type"));
        helium(
            &dir,
            &["infer-schema", "records.asn", "--type", "DataRecord"],
        )
        .failure()
        .stderr(contains("Types (for Address, Subscriber)"));
        let args = [
            "infer-schema",
            "records.asn",
            "--type",
            "DataRecord",
            "--import",
        ];
        helium(&dir, &[&args[..], &["more"]].concat())
            .success()
            .stdout(contains("signalling"));
        let files = ["more/types.asn1", "--import", "more/common.ASN"];
        helium(&dir, &[&args[..], &files].concat()).success();
        helium(&dir, &["infer-schema", "rows.csv", "--type", "A"])
            .failure()
            .stderr(contains("only for .asn"));
    }

    use predicates::prelude::PredicateBooleanExt;
}
