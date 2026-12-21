//! Export of decimals, dates and times, whose text depends on the unit or scale
//! in the schema, and import of the exported files.
#![cfg(feature = "cli")]

use std::collections::HashMap;
use std::path::Path;
use std::process::Command;

use helium::schema::encodings::default_encodings;
use helium::{
    CoderRegistry, ColumnSpec, DateUnit, FieldSpec, HeliumReader, HeliumWriter, I256,
    LogicalColumn, LogicalType, Schema, TimeUnit,
};

const DAY: i64 = 1_714_521_600; // 2024-05-01

fn datetime(unit: TimeUnit, timezone: Option<&str>) -> LogicalType {
    LogicalType::Datetime {
        unit,
        timezone: timezone.map(str::to_owned),
    }
}

fn times(values: Vec<i64>) -> LogicalColumn {
    LogicalColumn::Datetime { values }
}

/// Name, type, three values, and their text.
fn flat_columns() -> Vec<(&'static str, LogicalType, LogicalColumn, [&'static str; 3])> {
    vec![
        (
            "s",
            datetime(TimeUnit::Seconds, None),
            times(vec![DAY, -1, 0]),
            [
                "2024-05-01T00:00:00Z",
                "1969-12-31T23:59:59Z",
                "1970-01-01T00:00:00Z",
            ],
        ),
        (
            "ms",
            datetime(TimeUnit::Millis, Some("UTC")),
            times(vec![DAY * 1_000 + 7, -1, 0]),
            [
                "2024-05-01T00:00:00.007Z",
                "1969-12-31T23:59:59.999Z",
                "1970-01-01T00:00:00Z",
            ],
        ),
        (
            "us",
            datetime(TimeUnit::Micros, None),
            times(vec![DAY * 1_000_000 + 7, -1, 0]),
            [
                "2024-05-01T00:00:00.000007Z",
                "1969-12-31T23:59:59.999999Z",
                "1970-01-01T00:00:00Z",
            ],
        ),
        (
            "ns",
            datetime(TimeUnit::Nanos, Some("UTC")),
            times(vec![DAY * 1_000_000_000 + 7, i64::MIN, i64::MAX]),
            [
                "2024-05-01T00:00:00.000000007Z",
                "1677-09-21T00:12:43.145224192Z",
                "2262-04-11T23:47:16.854775807Z",
            ],
        ),
        (
            "dec",
            LogicalType::Decimal128 {
                precision: 5,
                scale: 2,
            },
            LogicalColumn::Decimal128 {
                values: vec![1234, -5, 0],
            },
            ["12.34", "-0.05", "0.00"],
        ),
        (
            "wide",
            LogicalType::Decimal128 {
                precision: 38,
                scale: 10,
            },
            LogicalColumn::Decimal128 {
                values: vec![10i128.pow(38) - 1, 1 - 10i128.pow(38), 1],
            },
            [
                "9999999999999999999999999999.9999999999",
                "-9999999999999999999999999999.9999999999",
                "0.0000000001",
            ],
        ),
        (
            "day",
            LogicalType::Date {
                unit: DateUnit::Days,
            },
            LogicalColumn::Date32 {
                values: vec![19_844, -1, 0],
            },
            ["2024-05-01", "1969-12-31", "1970-01-01"],
        ),
        (
            "day64",
            LogicalType::Date {
                unit: DateUnit::Millis,
            },
            LogicalColumn::Date64 {
                values: vec![DAY * 1_000, -86_400_000, 0],
            },
            ["2024-05-01", "1969-12-31", "1970-01-01"],
        ),
        (
            "time_s",
            LogicalType::Time {
                unit: TimeUnit::Seconds,
            },
            LogicalColumn::Time {
                values: vec![0, 86_399, 3_723],
            },
            ["00:00:00", "23:59:59", "01:02:03"],
        ),
        (
            "time_us",
            LogicalType::Time {
                unit: TimeUnit::Micros,
            },
            LogicalColumn::Time {
                values: vec![1, 86_399_999_999, 60_000_000],
            },
            ["00:00:00.000001", "23:59:59.999999", "00:01:00"],
        ),
        (
            "ns_time",
            LogicalType::Time {
                unit: TimeUnit::Nanos,
            },
            LogicalColumn::Time {
                values: vec![1, 86_399_999_999_999, 0],
            },
            ["00:00:00.000000001", "23:59:59.999999999", "00:00:00"],
        ),
        (
            "dur",
            LogicalType::Duration {
                unit: TimeUnit::Millis,
            },
            LogicalColumn::Duration {
                values: vec![-1, i64::MIN, 360_000_000],
            },
            ["-00:00:00.001", "-2562047788015:12:55.808", "100:00:00"],
        ),
        (
            "dec256",
            LogicalType::Decimal256 {
                precision: 76,
                scale: 3,
            },
            LogicalColumn::Decimal256 {
                values: ["9", "-9"]
                    .map(|digit| digit.replace('9', &"9".repeat(76)).parse().unwrap())
                    .into_iter()
                    .chain([I256::from(-5)])
                    .collect(),
            },
            [
                "9999999999999999999999999999999999999999999999999999999999999999999999999.999",
                "-9999999999999999999999999999999999999999999999999999999999999999999999999.999",
                "-0.005",
            ],
        ),
        (
            "uuid",
            LogicalType::Uuid,
            LogicalColumn::Uuid(vec![0, u128::MAX, 0x0198c3a4_5e6f_7abc_8def_0123456789ab]),
            [
                "00000000-0000-0000-0000-000000000000",
                "ffffffff-ffff-ffff-ffff-ffffffffffff",
                "0198c3a4-5e6f-7abc-8def-0123456789ab",
            ],
        ),
    ]
}

/// The name of a column and the text of its rows, empty for null.
type ColumnText = (String, [String; 4]);

/// Every flat column with a null row, and as a dictionary.
fn table() -> (Schema, HashMap<String, LogicalColumn>, Vec<ColumnText>) {
    let (mut specs, mut columns, mut texts) = (Vec::new(), HashMap::new(), Vec::new());
    let mut add = |name: String, lt: LogicalType, column, rows: [&str; 4]| {
        specs.push(ColumnSpec::new(
            name.clone(),
            lt.clone(),
            default_encodings(&lt),
        ));
        columns.insert(name.clone(), column);
        texts.push((name, rows.map(str::to_owned)));
    };
    for (name, lt, column, [a, b, c]) in flat_columns() {
        let dictionary = LogicalType::Dictionary {
            inner: Box::new(lt.clone()),
        };
        add(
            format!("{name}_dict"),
            dictionary,
            LogicalColumn::Dictionary {
                dictionary: Box::new(column.clone()),
                indices: vec![2, 0, 1, 0],
            },
            [c, a, b, a],
        );
        add(
            format!("{name}_null"),
            LogicalType::Nullable {
                inner: Box::new(lt),
            },
            LogicalColumn::Nullable {
                present: vec![true, false, true, true],
                value: Box::new(column),
            },
            [a, "", b, c],
        );
    }
    (Schema::new(specs), columns, texts)
}

fn write_he(path: &Path, schema: &Schema, columns: &HashMap<String, LogicalColumn>) {
    let file = std::fs::File::create(path).unwrap();
    let mut writer = HeliumWriter::new(file, schema.clone(), &CoderRegistry::default()).unwrap();
    for spec in &schema.columns {
        writer
            .write_column(&spec.name, columns[&spec.name].clone())
            .unwrap();
    }
    writer.finish().unwrap();
}

fn read_he(path: &Path) -> (Schema, HashMap<String, LogicalColumn>) {
    let file = std::fs::File::open(path).unwrap();
    let mut reader = HeliumReader::new(file, &CoderRegistry::default()).unwrap();
    (reader.schema().clone(), reader.read_all().unwrap())
}

fn convert(from: &Path, to: &Path, schema: Option<&Path>) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_helium"));
    command.arg("convert").arg(from).arg("-o").arg(to);
    if let Some(schema) = schema {
        command.arg("--schema").arg(schema);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{} -> {}: {}",
        from.display(),
        to.display(),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The rows of a column as text, whether or not it is a dictionary.
fn rows(schema: &Schema, columns: &HashMap<String, LogicalColumn>, name: &str) -> Vec<String> {
    let spec = schema.columns.iter().find(|c| c.name == name).unwrap();
    let mut out = Vec::new();
    helium::schema::csv::write_csv(&Schema::new(vec![spec.clone()]), columns, &mut out).unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .skip(1)
        .map(|line| line.trim_matches('"').to_owned())
        .collect()
}

#[test]
fn text_has_the_unit_and_scale_of_the_column() {
    let (schema, columns, texts) = table();
    let mut json = Vec::new();
    helium::schema::json::write_json(&schema, &columns, &mut json).unwrap();
    let json: Vec<serde_json::Value> = String::from_utf8(json)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for (name, want) in &texts {
        assert_eq!(rows(&schema, &columns, name), want, "csv {name}");
        for (row, want) in json.iter().zip(want) {
            assert_eq!(row[name].as_str().unwrap_or(""), want, "json {name}");
        }
    }
}

#[test]
fn nested_values_have_the_unit_and_scale_of_their_field() {
    let us = datetime(TimeUnit::Micros, None);
    let lt = LogicalType::Nullable {
        inner: Box::new(LogicalType::Struct {
            fields: vec![
                FieldSpec::new("at", us.clone(), default_encodings(&us)),
                FieldSpec::new(
                    "all",
                    LogicalType::List {
                        inner: Box::new(us),
                    },
                    vec![],
                ),
            ],
        }),
    };
    let schema = Schema::new(vec![ColumnSpec::new("v", lt, vec![])]);
    let columns = HashMap::from([(
        "v".to_owned(),
        LogicalColumn::Nullable {
            present: vec![false, true],
            value: Box::new(LogicalColumn::Struct {
                fields: vec![
                    ("at".into(), times(vec![DAY * 1_000_000])),
                    (
                        "all".into(),
                        LogicalColumn::List {
                            offsets: vec![0, 2],
                            values: Box::new(times(vec![0, 1])),
                        },
                    ),
                ],
            }),
        },
    )]);

    let mut csv = Vec::new();
    helium::schema::csv::write_csv(&schema, &columns, &mut csv).unwrap();
    assert_eq!(
        String::from_utf8(csv).unwrap(),
        "v.at,v.all\n,\n2024-05-01T00:00:00Z,\
         \"[\"\"1970-01-01T00:00:00Z\"\",\"\"1970-01-01T00:00:00.000001Z\"\"]\"\n"
    );
    let mut json = Vec::new();
    helium::schema::json::write_json(&schema, &columns, &mut json).unwrap();
    assert_eq!(
        String::from_utf8(json).unwrap(),
        "{\"v\":null}\n{\"v\":{\"all\":[\"1970-01-01T00:00:00Z\",\"1970-01-01T00:00:00.000001Z\"],\
         \"at\":\"2024-05-01T00:00:00Z\"}}\n"
    );
}

/// The exported text, imported with the same schema, gives the same values.
#[test]
fn csv_and_json_come_back_with_the_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (mut schema, columns, mut texts) = table();
    // The loaders build dictionaries of strings and numbers only.
    schema.columns.retain(|c| c.name.ends_with("_null"));
    texts.retain(|(name, _)| name.ends_with("_null"));
    let he = dir.path().join("in.he");
    write_he(&he, &schema, &columns);
    let schema_path = dir.path().join("schema.json");
    std::fs::write(&schema_path, schema.to_json().unwrap()).unwrap();
    for extension in ["csv", "json"] {
        let external = dir.path().join("out").with_extension(extension);
        let back = dir.path().join("back.he");
        convert(&he, &external, None);
        convert(&external, &back, Some(&schema_path));
        let (_, got) = read_he(&back);
        for (name, want) in &texts {
            assert_eq!(rows(&schema, &got, name), want, "{extension} {name}");
        }
    }
}

/// Parquet and Avro have the types themselves, so no schema is needed.
#[test]
fn parquet_and_avro_keep_the_values() {
    let dir = tempfile::tempdir().unwrap();
    let (schema, columns, texts) = table();
    let he = dir.path().join("in.he");
    write_he(&he, &schema, &columns);
    for extension in ["parquet", "avro"] {
        let external = dir.path().join("out").with_extension(extension);
        let back = dir.path().join("back.he");
        convert(&he, &external, None);
        convert(&external, &back, None);
        let (got_schema, got) = read_he(&back);
        for (name, want) in &texts {
            // Avro stores these without their unit, and neither has durations.
            let bare = ["s_", "ns_", "day64_"].iter().any(|p| name.starts_with(p));
            if (extension == "avro" && bare) || name.starts_with("dur_") {
                continue;
            }
            assert_eq!(&rows(&got_schema, &got, name), want, "{extension} {name}");
        }
    }
}
