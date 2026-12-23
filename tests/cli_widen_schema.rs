//! `convert --schema` with data that does not fit the schema.
#![cfg(feature = "cli")]

use std::path::Path;
use std::process::{Command, Output};

use helium::schema::encodings::default_encodings;
use helium::{
    CoderRegistry, ColumnSpec, DataType, DateUnit, FieldSpec, HeliumReader, LogicalType, Schema,
    TimeUnit,
};
use tempfile::TempDir;

fn helium(dir: &TempDir, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_helium"));
    command.current_dir(dir.path()).args(args).output().unwrap()
}

/// Run a command that must succeed, and return what it prints.
fn ok(dir: &TempDir, args: &[&str]) -> String {
    let output = helium(dir, args);
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{args:?}: {message}");
    message
}

fn fails(dir: &TempDir, args: &[&str]) -> String {
    let output = helium(dir, args);
    assert!(!output.status.success(), "{args:?}");
    String::from_utf8(output.stderr).unwrap()
}

fn write(dir: &TempDir, name: &str, text: &str) {
    std::fs::write(dir.path().join(name), text).unwrap();
}

fn read(dir: &TempDir, name: &str) -> String {
    std::fs::read_to_string(dir.path().join(name)).unwrap()
}

fn schema(path: &Path) -> Schema {
    let file = std::fs::File::open(path).unwrap();
    let reader = HeliumReader::new(file, &CoderRegistry::default()).unwrap();
    reader.schema().clone()
}

fn primitive(data_type: DataType) -> LogicalType {
    LogicalType::Primitive { data_type }
}

fn nullable(inner: LogicalType) -> LogicalType {
    LogicalType::Nullable {
        inner: Box::new(inner),
    }
}

/// Convert `data` with the schema of `sample`. Returns the type of the column `a`, the
/// data that comes back, and the warnings.
fn reuse(extension: &str, sample: &str, data: &str) -> (LogicalType, String, String) {
    let dir = TempDir::new().unwrap();
    let [sample_file, data_file, back] =
        ["sample", "data", "back"].map(|name| format!("{name}.{extension}"));
    write(&dir, &sample_file, sample);
    write(&dir, &data_file, data);
    ok(&dir, &["infer-schema", &sample_file, "--out", "s.json"]);
    let convert = ["convert", &data_file, "-o", "x.he", "--schema", "s.json"];
    let message = ok(&dir, &convert);
    ok(&dir, &["convert", "x.he", "-o", &back]);
    let lt = schema(&dir.path().join("x.he")).columns[0]
        .logical_type
        .clone();
    let strict = helium(&dir, &[&convert[..], &["--strict-schema"]].concat());
    let warned = message.contains("warning");
    assert_eq!(strict.status.success(), !warned, "{data:?}: {message}");
    (lt, read(&dir, &back), message)
}

#[test]
fn csv_columns_get_a_type_that_all_values_fit() {
    let (int, float) = (primitive(DataType::I64), primitive(DataType::F64));
    let text = LogicalType::Utf8;
    for (sample, value, want, back) in [
        ("1", "2", int.clone(), "2"),
        ("1", "", nullable(int.clone()), ""),
        ("1", "1.5", float.clone(), "1.5"),
        ("1", "-", text.clone(), "-"),
        ("1.5", "2", float.clone(), "2"),
        ("1.5", "", nullable(float.clone()), ""),
        // A number type would change these.
        ("1", "007", text.clone(), "007"),
        ("1", "+5", text.clone(), "+5"),
        (
            "1",
            "9223372036854775808",
            text.clone(),
            "9223372036854775808",
        ),
        ("1.5", "-0", text.clone(), "-0"),
        ("1.5", "9007199254740993", text.clone(), "9007199254740993"),
        ("x", "2", text.clone(), "2"),
    ] {
        let data = format!("a,b\n{sample},1\n{sample},1\n{value},1\n");
        let (lt, got, message) = reuse("csv", &format!("a,b\n{sample},1\n"), &data);
        assert_eq!(lt, want, "{sample} {value}: {message}");
        let want = format!("a,b\n{sample},1\n{sample},1\n{back},1\n");
        assert_eq!(got, want, "{sample} {value}");
        if message.contains("warning") {
            assert!(message.contains("'a' is stored as"), "{message}");
            let reason = format!("row 3 has {value:?}");
            assert!(message.contains(&reason), "{message}");
            assert!(!message.contains("'b'"), "{message}");
        }
    }
}

#[test]
fn json_columns_get_a_type_that_all_values_fit() {
    for (sample, value) in [
        ("1", "null"),
        ("1", "1.5"),
        ("1", "true"),
        ("1", "18446744073709551615"),
        ("1.5", "9007199254740993"),
        ("true", "1"),
        ("1", "[1,2]"),
        ("[1]", "[1.5,null,2.5]"),
        ("[1]", "null"),
        (r#"{"x":1}"#, "null"),
        (r#"{"x":1}"#, r#"{"x":1.5}"#),
        (r#"{"x":1}"#, "3"),
        (r#"[{"x":1}]"#, r#"[{"x":"y"},{"x":"z"}]"#),
    ] {
        let sample = format!("{{\"a\":{sample},\"b\":1}}\n");
        let data = format!("{{\"a\":{value},\"b\":1}}\n");
        let (_, got, message) = reuse("json", &sample, &data);
        assert_eq!(got, data, "{message}");
        assert!(message.contains("warning: 'a"), "{message}");
    }

    let sample = "{\"a\":{\"x\":1,\"y\":1}}\n";
    let (_, _, message) = reuse("json", sample, "{\"a\":{\"x\":1.5,\"y\":1}}\n");
    let want = "'a.x' is stored as F64 instead of I64: row 1 has {\"x\":1.5,\"y\":1}";
    assert!(message.contains(want), "{message}");
}

/// What a sample cannot show is taken from the schema, where it fits.
#[test]
fn other_fields_keep_their_types() {
    let dir = TempDir::new().unwrap();
    let field = |name: &str, lt: LogicalType| {
        let encodings = default_encodings(&lt);
        FieldSpec::new(name, lt, encodings)
    };
    let time = LogicalType::Datetime {
        unit: TimeUnit::Seconds,
        timezone: None,
    };
    let fields = vec![field("t", time), field("x", primitive(DataType::I64))];
    let lt = LogicalType::Struct { fields };
    let schema = Schema::new(vec![ColumnSpec::new("a", lt, vec![])]);
    write(
        &dir,
        "s.json",
        std::str::from_utf8(&schema.to_json().unwrap()).unwrap(),
    );
    write(
        &dir,
        "d.json",
        "{\"a\":{\"t\":\"2026-12-23T10:00:00Z\",\"x\":0.5}}\n",
    );
    let message = ok(
        &dir,
        &["convert", "d.json", "-o", "x.he", "--schema", "s.json"],
    );
    assert!(
        message.contains("'a.x' is stored as F64 instead of I64"),
        "{message}"
    );
    assert!(!message.contains("a.t"), "{message}");
    ok(&dir, &["convert", "x.he", "-o", "back.json"]);
    assert_eq!(read(&dir, "back.json"), read(&dir, "d.json"));
}

#[test]
fn a_strict_schema_is_a_contract() {
    let dir = TempDir::new().unwrap();
    write(&dir, "sample.csv", "a,b\n1,x\n");
    ok(&dir, &["infer-schema", "sample.csv", "--out", "s.json"]);
    let rows: String = (1..=2500).map(|i| format!("{i},x\n")).collect();
    write(&dir, "good.csv", &format!("a,b\n{rows}"));
    write(&dir, "bad.csv", &format!("a,b\n{rows}-,x\n"));
    write(&dir, "more.csv", "a,b,c\n1,x,2\n");
    write(&dir, "less.csv", "b\nx\n");
    let convert = |input: &str, stripes: &'static str| {
        [
            "convert",
            input,
            "-o",
            "x.he",
            "--schema",
            "s.json",
            "--stripe-rows",
            stripes,
        ]
        .map(str::to_owned)
    };
    let strict = |input: &str, stripes| {
        let args = convert(input, stripes);
        let mut args: Vec<&str> = args.iter().map(String::as_str).collect();
        args.push("--strict-schema");
        helium(&dir, &args)
    };
    assert!(strict("good.csv", "1000").status.success());
    let before = std::fs::read(dir.path().join("x.he")).unwrap();
    for (input, stripes, want) in [
        (
            "bad.csv",
            "0",
            "column 'a' does not fit its type I64: row 2501 has \"-\"",
        ),
        (
            "bad.csv",
            "1000",
            "column 'a' does not fit its type I64: row 2501 has \"-\"",
        ),
        ("more.csv", "0", "columns that the schema does not have: c"),
        (
            "less.csv",
            "0",
            "column 'a' does not fit its type I64: the input does not have it",
        ),
    ] {
        let output = strict(input, stripes);
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(
            !output.status.success() && message.contains(want),
            "{message}"
        );
        // The file from before is still there.
        assert_eq!(std::fs::read(dir.path().join("x.he")).unwrap(), before);
    }

    // Without the flag, the same files are converted.
    for (input, stripes, want) in [
        (
            "bad.csv",
            "1000",
            "'a' is stored as Utf8 instead of I64: row 2501 has \"-\"",
        ),
        (
            "more.csv",
            "0",
            "left out, because the schema does not have them: c",
        ),
        (
            "less.csv",
            "0",
            "'a' is stored as Nullable<I64> instead of I64: the input does not have it",
        ),
    ] {
        let args = convert(input, stripes);
        let message = ok(&dir, &args.each_ref().map(String::as_str));
        assert!(message.contains(want), "{message}");
    }

    let message = fails(
        &dir,
        &["convert", "good.csv", "-o", "y.he", "--strict-schema"],
    );
    assert!(message.contains("--schema"), "{message}");
}

/// Numbers of different kinds in one JSON field, without a schema.
#[test]
fn json_numbers_do_not_change() {
    let dir = TempDir::new().unwrap();
    for (values, want) in [
        (["true", "1"], [r#"{"bool":true}"#, r#"{"int":1}"#]),
        (
            ["9007199254740993", "1.5"],
            [r#"{"int":9007199254740993}"#, r#"{"float":1.5}"#],
        ),
        (["1.5", "\"x\""], [r#"{"float":1.5}"#, r#"{"string":"x"}"#]),
        (["18446744073709551615", "1"], ["18446744073709551615", "1"]),
        (["2", "1.5"], ["2.0", "1.5"]),
    ] {
        let lines = |values: [&str; 2]| values.map(|v| format!("{{\"a\":{v}}}\n")).concat();
        write(&dir, "d.json", &lines(values));
        ok(&dir, &["convert", "d.json", "-o", "x.he"]);
        ok(&dir, &["convert", "x.he", "-o", "back.json"]);
        assert_eq!(read(&dir, "back.json"), lines(want));
    }
    // With all three kinds of numbers and text.
    write(&dir, "d.json", "{\"a\":1}\n{\"a\":1.5}\n{\"a\":\"x\"}\n");
    ok(&dir, &["optimize-schema", "d.json", "--out", "s.json"]);
    ok(
        &dir,
        &[
            "convert",
            "d.json",
            "-o",
            "x.he",
            "--schema",
            "s.json",
            "--strict-schema",
        ],
    );
}

/// Only the columns that do not fit change. The others keep what was chosen for them.
#[test]
fn encodings_and_groups_stay() {
    let dir = TempDir::new().unwrap();
    let table = |last: &str| {
        let mut random: u64 = 1;
        let mut csv = String::from("operator,cell,power\n");
        for _ in 0..3000 {
            random = random * 48_271 % 0x7fff_ffff;
            let c = random % 40;
            csv += &format!("op{},{},{}\n", c % 4, c * 7919, random % 97);
        }
        csv + last
    };
    write(&dir, "sample.csv", &table(""));
    ok(&dir, &["optimize-schema", "sample.csv", "--out", "s.json"]);
    let chosen = Schema::from_json(read(&dir, "s.json").as_bytes()).unwrap();
    assert_eq!(chosen.column_groups, [["operator", "cell"]]);
    let convert = |last: &str| {
        write(&dir, "d.csv", &table(last));
        ok(
            &dir,
            &["convert", "d.csv", "-o", "x.he", "--schema", "s.json"],
        );
        ok(&dir, &["convert", "x.he", "-o", "back.csv"]);
        assert!(read(&dir, "back.csv") == read(&dir, "d.csv"));
        schema(&dir.path().join("x.he"))
    };
    assert_eq!(convert(""), chosen);

    let wider = convert("op1,5,\n");
    assert_eq!(wider.columns[..2], chosen.columns[..2]);
    assert_eq!(wider.column_groups, chosen.column_groups);
    let (power, before) = (&wider.columns[2], &chosen.columns[2]);
    assert_eq!(power.logical_type, nullable(before.logical_type.clone()));
    assert_eq!(power.encodings[1..], before.encodings[..]);

    let wider = convert("op1,new cell,5\n");
    assert_eq!(wider.columns[1].logical_type, LogicalType::Utf8);
    assert_eq!(wider.columns[2], chosen.columns[2]);
    assert_eq!(wider.column_groups, chosen.column_groups);
}

/// Parquet files have times as numbers of a unit, which must not end up as text.
#[test]
fn times_keep_their_meaning() {
    let dir = TempDir::new().unwrap();
    let time = |unit| LogicalType::Datetime {
        unit,
        timezone: None,
    };
    let date = LogicalType::Date {
        unit: DateUnit::Days,
    };
    let day = "\"2026-12-24\"";
    let instant = "\"2026-12-24T10:00:00.250Z\"";
    let (ms, us, s) = (TimeUnit::Millis, TimeUnit::Micros, TimeUnit::Seconds);
    for (from, value, to, fits) in [
        (date, day, LogicalType::Utf8, false),
        (time(ms), instant, LogicalType::Utf8, false),
        (time(ms), instant, time(us), true),
        (time(us), instant, time(ms), true),
        (time(ms), instant, time(s), false),
    ] {
        for (name, lt) in [("from.json", &from), ("to.json", &to)] {
            let column = ColumnSpec::new("a", lt.clone(), default_encodings(lt));
            let json = Schema::new(vec![column]).to_json().unwrap();
            write(&dir, name, std::str::from_utf8(&json).unwrap());
        }
        write(&dir, "d.json", &format!("{{\"a\":{value}}}\n"));
        ok(
            &dir,
            &["convert", "d.json", "-o", "d.he", "--schema", "from.json"],
        );
        ok(&dir, &["convert", "d.he", "-o", "d.parquet"]);
        let message = ok(
            &dir,
            &["convert", "d.parquet", "-o", "x.he", "--schema", "to.json"],
        );
        assert_eq!(
            message.contains("warning"),
            !fits,
            "{from:?} {to:?}: {message}"
        );
        let stored = schema(&dir.path().join("x.he")).columns[0]
            .logical_type
            .clone();
        assert_eq!(stored, if fits { to } else { from });
        ok(&dir, &["convert", "x.he", "-o", "back.json"]);
        let back = read(&dir, "back.json").replace("250000", "250");
        assert_eq!(back, read(&dir, "d.json"));
    }
}
