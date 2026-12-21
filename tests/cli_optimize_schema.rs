//! Integration tests for `helium optimize-schema`, focused on `--sample-rows`.
#![cfg(feature = "cli")]

use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::TempDir;

fn helium() -> Command {
    Command::cargo_bin("helium").expect("helium binary not found")
}

/// Write a small CSV with more rows than the sample cap.
fn write_csv(dir: &TempDir) -> std::path::PathBuf {
    let path = dir.path().join("data.csv");
    let mut s = String::from("id,label\n");
    for i in 0..50 {
        s.push_str(&format!("{i},row{}\n", i % 3));
    }
    std::fs::write(&path, s).unwrap();
    path
}

#[test]
fn optimize_schema_sampled_emits_valid_schema() {
    let dir = TempDir::new().unwrap();
    let csv = write_csv(&dir);
    let out = dir.path().join("schema.json");

    // Sample only the first 5 rows (exercises the early-stop sampling path).
    helium()
        .args([
            "optimize-schema",
            csv.to_str().unwrap(),
            "--sample-rows",
            "5",
            "--out",
            out.to_str().unwrap(),
        ])
        .assert()
        .success();

    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&out).unwrap()).expect("valid schema JSON");
    let cols = json["columns"].as_array().expect("columns array");
    assert_eq!(cols.len(), 2, "id + label");

    // The emitted schema applies to the FULL file (all 50 rows convert + verify).
    let he = dir.path().join("data.he");
    helium()
        .args([
            "convert",
            csv.to_str().unwrap(),
            "-o",
            he.to_str().unwrap(),
            "--schema",
            out.to_str().unwrap(),
        ])
        .assert()
        .success();
    helium()
        .args(["verify", he.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicate::str::contains("50 rows"));
}

/// Rows after the sample may hold values unlike any in it: here negative numbers and
/// empty lists.
#[test]
fn schema_from_a_sample_fits_the_other_rows() {
    let dir = TempDir::new().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    let mut rows = String::new();
    let mut state = 1u64;
    for _ in 0..12_000 {
        // Without a pattern, or the optimizer picks an encoding that finds it.
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let small = (state >> 33) % 1000;
        let wide = 5_000_000_000 + small;
        rows += &format!("{{\"small\":{small},\"wide\":{wide},\"list\":[{small}]}}\n");
    }
    rows += "{\"small\":-5,\"wide\":-9000000000,\"list\":[]}\n";
    std::fs::write(path("in.json"), &rows).unwrap();
    let run = |args: &[&str]| helium().args(args).assert().success();
    run(&[
        "optimize-schema",
        &path("in.json"),
        "--sample-rows",
        "10000",
        "--out",
        &path("schema.json"),
    ]);
    run(&[
        "convert",
        &path("in.json"),
        "-o",
        &path("out.he"),
        "--schema",
        &path("schema.json"),
    ]);
    run(&["convert", &path("out.he"), "-o", &path("back.json")]);
    let parse = |text: &str| -> Vec<serde_json::Value> {
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    let back = std::fs::read_to_string(path("back.json")).unwrap();
    assert_eq!(parse(&back), parse(&rows));
}

#[test]
fn optimize_schema_whole_file_with_zero() {
    let dir = TempDir::new().unwrap();
    let csv = write_csv(&dir);
    // --sample-rows 0 = whole file; should still succeed.
    helium()
        .args([
            "optimize-schema",
            csv.to_str().unwrap(),
            "--sample-rows",
            "0",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"columns\""));
}

/// Regression: when the optimizer promotes a low-cardinality column to a
/// `Dictionary`, `convert --schema` must materialize it from the flat CSV
/// (load the inner column, then dict-encode) — it used to bail with
/// "dict types are not directly loadable from flat files".
#[test]
fn optimize_then_convert_with_dict_promotion() {
    let dir = TempDir::new().unwrap();
    let csv = dir.path().join("low_card.csv");
    // 3000 rows, a low-cardinality column of 6 distinct longish strings —
    // strongly favours dictionary, so the optimizer promotes it.
    let mut s = String::from("id;label\n");
    let cats = [
        "neighbor_cell_region_alpha",
        "neighbor_cell_region_bravo",
        "neighbor_cell_region_charlie",
        "neighbor_cell_region_delta",
        "neighbor_cell_region_echo",
        "neighbor_cell_region_foxtrot",
    ];
    // At 20k rows the measured dict pipeline beats the plain one, so the
    // optimizer promotes the low-cardinality column to a Dictionary.
    for i in 0..20000 {
        s.push_str(&format!("{i};{}\n", cats[i % cats.len()]));
    }
    std::fs::write(&csv, s).unwrap();

    let schema = dir.path().join("schema.json");
    helium()
        .args([
            "optimize-schema",
            csv.to_str().unwrap(),
            "--delimiter",
            ";",
            "--out",
            schema.to_str().unwrap(),
        ])
        .assert()
        .success();

    // The optimizer should have promoted the label column to a dictionary.
    let schema_json = std::fs::read_to_string(&schema).unwrap();
    assert!(
        schema_json.contains("\"dictionary\""),
        "expected a dictionary-promoted column in the optimized schema"
    );

    // The step that used to crash: convert the CSV using that schema.
    let he = dir.path().join("out.he");
    helium()
        .args([
            "convert",
            csv.to_str().unwrap(),
            "-o",
            he.to_str().unwrap(),
            "--schema",
            schema.to_str().unwrap(),
            "--delimiter",
            ";",
        ])
        .assert()
        .success();
    assert!(he.exists(), ".he was not written");

    // And it reads back (round-trip through the dict pipeline).
    let back = dir.path().join("back.csv");
    helium()
        .args([
            "convert",
            he.to_str().unwrap(),
            "-o",
            back.to_str().unwrap(),
        ])
        .assert()
        .success();
    let back_csv = std::fs::read_to_string(&back).unwrap();
    assert_eq!(back_csv.lines().count(), 20001, "header + 20000 rows");
    assert!(back_csv.contains("neighbor_cell_region_charlie"));
}

/// Repeating averages and strings become dictionaries, which every output format and every
/// input format has to handle.
#[test]
fn dictionaries_survive_every_format() {
    let dir = TempDir::new().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    let run = |args: &[&str]| {
        helium().args(args).assert().success();
    };
    let mut csv = String::from("id,rsrp,rsrq,cell\n");
    for i in 0u64..20_000 {
        let pick = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
        let average = -((pick % 499 + 1200) as f64) / 13.0;
        // Every seventh rsrq is missing.
        let other = if i % 7 == 0 {
            String::new()
        } else {
            format!("{:?}", average / 11.0)
        };
        let cell = pick % 7;
        csv.push_str(&format!("{i},{average:?},{other},neighbor_cell_{cell}\n"));
    }
    std::fs::write(path("in.csv"), &csv).unwrap();
    run(&[
        "optimize-schema",
        &path("in.csv"),
        "--out",
        &path("schema.json"),
    ]);
    let schema = std::fs::read_to_string(path("schema.json")).unwrap();
    assert_eq!(schema.matches("\"dictionary\"").count(), 3, "{schema}");

    let to_he = |input: &str, output: &str| {
        run(&[
            "convert",
            &path(input),
            "-o",
            &path(output),
            "--schema",
            &path("schema.json"),
            "--stripe-rows",
            "7000",
        ]);
    };
    to_he("in.csv", "csv.he");
    let expected = std::fs::read(path("csv.he")).unwrap();
    for format in ["csv", "ndjson", "avro", "parquet"] {
        let exported = format!("out.{format}");
        run(&["convert", &path("csv.he"), "-o", &path(&exported)]);
        if format == "csv" {
            let text = std::fs::read_to_string(path(&exported)).unwrap();
            assert_eq!(text, csv.replace(".0,", ",").replace(".0\n", "\n"));
        }
        // The file must not depend on where the rows came from.
        to_he(&exported, "back.he");
        assert!(
            std::fs::read(path("back.he")).unwrap() == expected,
            "{format} changed the data"
        );
    }
}

/// `convert --optimize` is `optimize-schema` and `convert --schema` in one step.
#[test]
fn convert_optimize_equals_the_two_steps() {
    let dir = TempDir::new().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    let run = |args: &[&str]| {
        helium().args(args).assert().success();
    };
    let mut csv = String::from("id;cell;value\n");
    for i in 0u64..30_000 {
        let pick = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
        csv.push_str(&format!(
            "{i};cell_{};{:?}\n",
            pick % 7,
            (pick % 499) as f64 / 13.0
        ));
    }
    std::fs::write(path("in.csv"), &csv).unwrap();

    // The sample is one stripe, but at least 10,000 rows.
    for (stripe_rows, sample_rows) in [("0", "200000"), ("15000", "15000"), ("1000", "10000")] {
        run(&[
            "optimize-schema",
            &path("in.csv"),
            "--delimiter",
            ";",
            "--sample-rows",
            sample_rows,
            "--out",
            &path("schema.json"),
        ]);
        let convert = |output: &str, extra: &[&str]| {
            let (input, output) = (path("in.csv"), path(output));
            let mut args = vec!["convert", &input, "-o", &output, "--delimiter", ";"];
            args.extend(["--stripe-rows", stripe_rows]);
            args.extend(extra);
            run(&args);
            std::fs::read(&output).unwrap()
        };
        let two_steps = convert("two.he", &["--schema", &path("schema.json")]);
        let one_step = convert("one.he", &["--optimize"]);
        let default = convert("default.he", &[]);
        assert_eq!(one_step, two_steps, "stripe rows {stripe_rows}");
        assert!(one_step.len() < default.len(), "stripe rows {stripe_rows}");
    }

    run(&[
        "convert",
        &path("one.he"),
        "-o",
        &path("back.csv"),
        "--delimiter",
        ";",
    ]);
    let back = std::fs::read_to_string(path("back.csv")).unwrap();
    assert_eq!(back.replace(".0\n", "\n"), csv.replace(".0\n", "\n"));
}

#[test]
fn convert_optimize_edge_cases() {
    let dir = TempDir::new().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    std::fs::write(path("empty.csv"), "a,b\n").unwrap();
    let (empty, out) = (path("empty.csv"), path("empty.he"));
    let convert = |extra: &[&str]| {
        let mut command = helium();
        command.args(["convert", &empty, "-o", &out, "--optimize"]);
        command.args(extra).assert()
    };
    convert(&[]).success();
    convert(&["--schema", "x.json"])
        .failure()
        .stderr(predicates::str::contains("cannot be used with"));
    // A schema file has no rows to measure.
    std::fs::write(
        path("a.avsc"),
        r#"{"type":"record","name":"r","fields":[]}"#,
    )
    .unwrap();
    helium()
        .args(["convert", &path("a.avsc"), "-o", &out, "--optimize"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("no row data"));
}
