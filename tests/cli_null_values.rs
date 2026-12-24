//! `--null-value`: texts in CSV files that mean null.
#![cfg(feature = "cli")]

use std::process::Command;

use helium::{CoderRegistry, HeliumReader, Schema};
use tempfile::TempDir;

/// Run the program in `dir`. Returns what it prints, and whether it succeeded.
fn helium(dir: &TempDir, args: &[&str]) -> (String, bool) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_helium"));
    let output = command.current_dir(dir.path()).args(args).output().unwrap();
    let message = String::from_utf8(output.stderr).unwrap();
    (message, output.status.success())
}

fn ok(dir: &TempDir, args: &[&str]) -> String {
    let (message, success) = helium(dir, args);
    assert!(success, "{args:?}: {message}");
    message
}

fn fails(dir: &TempDir, args: &[&str]) -> String {
    let (message, success) = helium(dir, args);
    assert!(!success, "{args:?}: {message}");
    message
}

fn write(dir: &TempDir, name: &str, text: &str) {
    std::fs::write(dir.path().join(name), text).unwrap();
}

fn read(dir: &TempDir, name: &str) -> String {
    std::fs::read_to_string(dir.path().join(name)).unwrap()
}

/// The types in a schema file, in short.
fn types(dir: &TempDir, name: &str) -> Vec<String> {
    let schema = Schema::from_json(read(dir, name).as_bytes()).unwrap();
    let types = schema
        .columns
        .iter()
        .map(|c| format!("{:?}", c.logical_type));
    types
        .map(|t| {
            let nullable = if t.contains("Nullable") { "null " } else { "" };
            let kinds = ["I64", "F64", "Utf8"];
            let kind = kinds.iter().find(|k| t.contains(**k)).unwrap();
            format!("{nullable}{kind}")
        })
        .collect()
}

#[test]
fn numbers_stay_numbers() {
    let dir = TempDir::new().unwrap();
    write(
        &dir,
        "d.csv",
        "snr,rsrp,country\n1.5,-999,NA\n-,-80,DE\n,-90,-\n",
    );
    for (nulls, want, back) in [
        (
            &[][..],
            ["null Utf8", "I64", "null Utf8"],
            "1.5,-999,\n-,-80,DE\n,-90,-\n",
        ),
        // `NA` is no longer null.
        (
            &["--null-value", "-"],
            ["null F64", "I64", "null Utf8"],
            "1.5,-999,NA\n,-80,DE\n,-90,\n",
        ),
        (
            &[
                "--null-value",
                "-",
                "--null-value",
                "-999",
                "--null-value=NA",
            ],
            ["null F64", "null I64", "null Utf8"],
            "1.5,,\n,-80,DE\n,-90,\n",
        ),
        // Only the empty text.
        (
            &["--null-value", ""],
            ["null Utf8", "I64", "Utf8"],
            "1.5,-999,NA\n-,-80,DE\n,-90,-\n",
        ),
    ] {
        for command in ["infer-schema", "optimize-schema"] {
            let args = [command, "d.csv", "--out", "s.json"];
            ok(&dir, &[&args[..], nulls].concat());
            assert_eq!(types(&dir, "s.json"), want, "{command} {nulls:?}");
        }
        for how in [
            &[][..],
            &["--optimize"],
            &["--stripe-rows", "1"],
            &["--schema", "s.json", "--strict-schema"],
        ] {
            let args = ["convert", "d.csv", "-o", "x.he"];
            ok(&dir, &[&args[..], how, nulls].concat());
            ok(&dir, &["convert", "x.he", "-o", "back.csv"]);
            let want = format!("snr,rsrp,country\n{back}");
            assert_eq!(read(&dir, "back.csv"), want, "{how:?} {nulls:?}");
        }
    }
}

#[test]
fn the_schema_keeps_the_null_values() {
    let dir = TempDir::new().unwrap();
    write(&dir, "1.csv", "snr\n1.5\n");
    write(&dir, "2.csv", "snr\n2.5\n-\n");
    let null = ["--null-value", "-"];
    let kept = |name: &str| {
        Schema::from_json(read(&dir, name).as_bytes())
            .unwrap()
            .null_values
    };
    let stored = || {
        let file = std::fs::File::open(dir.path().join("x.he")).unwrap();
        let reader = HeliumReader::new(file, &CoderRegistry::default()).unwrap();
        reader.schema().null_values.clone()
    };
    let args = ["optimize-schema", "1.csv", "2.csv", "--out", "s.json"];
    let notes = ok(&dir, &[&args[..], &null].concat());
    let note = "'snr' is stored as Nullable<F64> instead of F64, because of '2.csv'";
    assert!(notes.contains(note), "{notes}");
    assert_eq!(kept("s.json"), ["-"]);

    let args = ["convert", "2.csv", "-o", "x.he", "--schema", "s.json"];
    let strict = [&args[..], &["--strict-schema"]].concat();
    ok(&dir, &strict);
    assert_eq!(stored(), ["-"]);
    ok(&dir, &["convert", "x.he", "-o", "back.csv"]);
    assert_eq!(read(&dir, "back.csv"), "snr\n2.5\n\"\"\n");

    // The command replaces what the schema says.
    let other = ["--null-value", "x"];
    let message = fails(&dir, &[&strict[..], &other].concat());
    assert!(message.contains("row 2 has \"-\""), "{message}");
    let message = ok(&dir, &[&args[..], &other].concat());
    let warning = "'snr' is stored as Utf8 instead of Nullable<F64>: row 2 has \"-\"";
    assert!(message.contains(warning), "{message}");
    assert_eq!(stored(), ["x"]);

    // The texts are about CSV files. In others, `-` is what it is.
    write(&dir, "d.json", "{\"snr\":\"-\"}\n");
    let message = fails(&dir, &[&["convert", "d.json"], &strict[2..]].concat());
    assert!(message.contains("row 1 has \"-\""), "{message}");

    // A schema without them gets them, and the column can then be null.
    ok(&dir, &["infer-schema", "1.csv", "--out", "s.json"]);
    assert!(kept("s.json").is_empty());
    assert!(!read(&dir, "s.json").contains("null_values"));
    let message = ok(&dir, &[&args[..], &null].concat());
    let warning = "'snr' is stored as Nullable<F64> instead of F64: row 2 has \"-\"";
    assert!(message.contains(warning), "{message}");
    assert_eq!(stored(), ["-"]);

    // Also when columns are taken out of the file, and without a schema.
    for how in [&[][..], &["--optimize"]] {
        let args = ["convert", "2.csv", "-o", "y.he"];
        ok(&dir, &[&args[..], &null, how].concat());
        ok(&dir, &["slice", "y.he", "-o", "x.he", "--columns", "snr"]);
        assert_eq!(stored(), ["-"]);
    }
    ok(&dir, &["convert", "1.csv", "-o", "x.he"]);
    assert!(stored().is_empty());
}

#[test]
fn only_for_csv() {
    let dir = TempDir::new().unwrap();
    write(&dir, "d.json", "{\"a\":\"-\"}\n");
    let null = ["--null-value", "-"];
    for args in [
        &["infer-schema", "d.json"][..],
        &["optimize-schema", "d.json"],
        &["convert", "d.json", "-o", "x.he"],
    ] {
        let message = fails(&dir, &[args, &null].concat());
        assert!(message.contains("only for CSV"), "{message}");
    }
    assert!(!dir.path().join("x.he").exists());
    ok(&dir, &["convert", "d.json", "-o", "x.he"]);
    let args = ["convert", "x.he", "-o", "d.csv"];
    let message = ok(&dir, &[&args[..], &null].concat());
    assert!(message.contains("--null-value has no effect"), "{message}");
}
