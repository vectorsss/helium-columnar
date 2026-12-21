//! 16-bit floats, wide decimals, times of day, durations and UUIDs in files with
//! several stripes, in Arrow and Parquet, and UUIDs found in text.
#![cfg(feature = "cli")]

use std::collections::HashMap;
use std::path::Path;
use std::process::Command;

use helium::schema::encodings::default_encodings;
use helium::{
    CoderRegistry, ColumnData, ColumnSpec, DataType, FieldSpec, HeliumReader, HeliumWriter, I256,
    LogicalColumn, LogicalType, Schema, TimeUnit, f16,
};

type Rows = Vec<(&'static str, LogicalType, LogicalColumn)>;

fn nullable(inner: LogicalType) -> LogicalType {
    LogicalType::Nullable {
        inner: Box::new(inner),
    }
}

/// UUIDs without a pattern, the same on every run.
fn uuid(i: u64) -> u128 {
    let mix = |x: u64| {
        let x = (x ^ x >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let x = (x ^ x >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ x >> 31
    };
    let (high, low) = (mix(2 * i + 1), mix(2 * i + 2));
    u128::from(high) << 64 | u128::from(low)
}

/// Every type on its own, nullable, in a list, in a struct and as a map key.
fn columns(rows: std::ops::Range<u64>) -> Rows {
    let n = rows.clone().count();
    let signed = || rows.clone().map(|i| i as i64 * 7_919 - 20_000);
    let leaves: Rows = vec![
        (
            "f16",
            LogicalType::Primitive {
                data_type: DataType::F16,
            },
            LogicalColumn::Primitive(ColumnData::F16(
                rows.clone()
                    .map(|i| f16::from_bits((i as u16).wrapping_mul(601)))
                    .collect(),
            )),
        ),
        (
            "dec",
            LogicalType::Decimal256 {
                precision: 76,
                scale: 5,
            },
            LogicalColumn::Decimal256 {
                values: signed()
                    .map(|v| I256::from_parts(i128::from(v), (v as u128) << 90))
                    .collect(),
            },
        ),
        (
            "time",
            LogicalType::Time {
                unit: TimeUnit::Millis,
            },
            LogicalColumn::Time {
                values: signed().map(|v| v.rem_euclid(86_400_000)).collect(),
            },
        ),
        (
            "dur",
            LogicalType::Duration {
                unit: TimeUnit::Nanos,
            },
            LogicalColumn::Duration {
                values: signed().collect(),
            },
        ),
        (
            "uuid",
            LogicalType::Uuid,
            LogicalColumn::Uuid(rows.clone().map(uuid).collect()),
        ),
    ];
    let mut out = leaves.clone();
    for (name, lt, column) in leaves {
        // Two rows without a value, then one that has it, and so on.
        let name = |suffix: &str| -> &'static str { format!("{name}_{suffix}").leak() };
        out.push((
            name("null"),
            nullable(lt.clone()),
            LogicalColumn::Nullable {
                present: (0..3 * n).map(|i| i % 3 == 2).take(n).collect(),
                value: Box::new(column.clone().slice(0, n / 3).unwrap()),
            },
        ));
        out.push((
            name("list"),
            LogicalType::List {
                inner: Box::new(lt.clone()),
            },
            LogicalColumn::List {
                offsets: (0..=n as u32).map(|i| i / 2 * 2).collect(),
                values: Box::new(column.clone().slice(0, n / 2 * 2).unwrap()),
            },
        ));
        out.push((
            name("struct"),
            LogicalType::Struct {
                fields: vec![FieldSpec::new("x", lt.clone(), default_encodings(&lt))],
            },
            LogicalColumn::Struct {
                fields: vec![("x".into(), column.clone())],
            },
        ));
        if name("") != "f16_" {
            let map = |key, value| LogicalType::Map {
                key: Box::new(key),
                value: Box::new(value),
            };
            out.push((
                name("map"),
                map(lt.clone(), lt),
                LogicalColumn::Map {
                    offsets: (0..=n as u32).collect(),
                    keys: Box::new(column.clone()),
                    values: Box::new(column),
                },
            ));
        }
    }
    out
}

fn schema(rows: &Rows) -> Schema {
    let spec = |(name, lt, _): &(&str, LogicalType, _)| {
        ColumnSpec::new(*name, lt.clone(), default_encodings(lt))
    };
    Schema::new(rows.iter().map(spec).collect())
}

fn write_he(path: &Path, stripes: Vec<Rows>) {
    let file = std::fs::File::create(path).unwrap();
    let mut writer =
        HeliumWriter::new(file, schema(&stripes[0]), &CoderRegistry::default()).unwrap();
    for (i, stripe) in stripes.into_iter().enumerate() {
        if i > 0 {
            writer.finish_stripe().unwrap();
        }
        for (name, _, column) in stripe {
            writer.write_column(name, column).unwrap();
        }
    }
    writer.finish().unwrap();
}

fn read_he(path: &Path) -> (Schema, HashMap<String, LogicalColumn>) {
    let file = std::fs::File::open(path).unwrap();
    let mut reader = HeliumReader::new(file, &CoderRegistry::default()).unwrap();
    (reader.schema().clone(), reader.read_all().unwrap())
}

fn convert(args: &[&Path]) {
    let output = Command::new(env!("CARGO_BIN_EXE_helium"))
        .arg("convert")
        .args([args[0], Path::new("-o"), args[1]])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Debug output tells -0.0 from 0.0 and treats all NaN as equal.
fn text(column: &LogicalColumn) -> String {
    format!("{column:?}")
}

#[test]
fn stripes_are_joined_and_parquet_keeps_the_types() {
    let dir = tempfile::tempdir().unwrap();
    let [he, parquet, back] = ["a.he", "a.parquet", "b.he"].map(|name| dir.path().join(name));
    // The rows of a stripe must be a multiple of 6 for the lists and nulls to line up.
    write_he(
        &he,
        vec![columns(0..600), columns(600..606), columns(606..1_206)],
    );
    let want = columns(0..1_206);
    let (_, got) = read_he(&he);
    convert(&[&he, &parquet]);
    convert(&[&parquet, &back]);
    let (back_schema, back) = read_he(&back);
    for (name, lt, column) in want {
        if !name.contains("_null") && !name.contains("_list") {
            assert_eq!(text(&got[name]), text(&column), "{name}");
        }
        // Parquet has no durations.
        if !name.starts_with("dur") {
            assert_eq!(text(&back[name]), text(&got[name]), "parquet {name}");
            let spec = back_schema.columns.iter().find(|c| c.name == name).unwrap();
            assert_eq!(
                without_encodings(&spec.logical_type),
                without_encodings(&lt),
                "{name}"
            );
        }
    }
}

fn without_encodings(lt: &LogicalType) -> String {
    match lt {
        LogicalType::Struct { fields } => {
            let fields: Vec<_> = fields.iter().map(|f| (&f.name, &f.logical_type)).collect();
            format!("{fields:?}")
        }
        other => format!("{other:?}"),
    }
}

/// A leaf whose values cannot be told apart by position: nulls and lists are
/// compared here, where the expected columns are built in one piece.
#[cfg(feature = "arrow")]
#[test]
fn arrow_keeps_the_types_and_values() {
    use helium::arrow::{from_arrow_array, schema_from_arrow, schema_to_arrow, to_arrow_array};

    let rows = columns(0..606);
    let schema = schema(&rows);
    let arrow_schema = schema_to_arrow(&schema);
    let again = schema_from_arrow(&arrow_schema).unwrap();
    for (((name, lt, column), field), spec) in
        rows.iter().zip(arrow_schema.fields()).zip(&again.columns)
    {
        let array = to_arrow_array(column, lt).unwrap();
        assert_eq!(array.data_type(), field.data_type(), "{name}");
        assert_eq!(
            without_encodings(&spec.logical_type),
            without_encodings(lt),
            "{name}"
        );
        let back = from_arrow_array(&array, &spec.logical_type).unwrap();
        assert_eq!(text(&back), text(column), "{name}");
    }
}

fn csv(path: &Path, header: &str, rows: impl Iterator<Item = String>) {
    let lines: Vec<String> = std::iter::once(header.to_owned()).chain(rows).collect();
    std::fs::write(path, lines.join("\n") + "\n").unwrap();
}

#[test]
fn uuids_in_text_are_found_and_come_back_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name);
    // More rows than the sample that decides on the other types. Only `mixed` and
    // `upper` have rows that would not come back unchanged.
    csv(
        &path("a.csv"),
        "id,null,mixed,upper",
        (0..3_000).map(|i| {
            let id = helium::format_uuid(uuid(i));
            let null = if i % 2 == 0 { "" } else { &id };
            let mixed = if i == 2_500 { "unknown" } else { &id };
            let upper = if i == 2_500 {
                id.to_uppercase()
            } else {
                id.clone()
            };
            format!("{id},{null},{mixed},{upper}")
        }),
    );
    for extension in ["csv", "json"] {
        convert(&[&path("a.csv"), &path("a.he")]);
        let middle = path("b").with_extension(extension);
        convert(&[&path("a.he"), &middle]);
        convert(&[&middle, &path("b.he")]);
        convert(&[&path("b.he"), &path("c.csv")]);
        let read = |name| std::fs::read_to_string(path(name)).unwrap();
        let sorted = |text: String| {
            // JSON sorts the columns by name.
            let mut cells: Vec<String> = text
                .lines()
                .map(|line| {
                    let mut cells: Vec<&str> = line.split(',').collect();
                    cells.sort_unstable();
                    cells.join(",")
                })
                .collect();
            cells.sort_unstable();
            cells
        };
        assert_eq!(sorted(read("c.csv")), sorted(read("a.csv")), "{extension}");
        let (schema, _) = read_he(&path("b.he"));
        for spec in &schema.columns {
            let want = match spec.name.as_str() {
                "id" => LogicalType::Uuid,
                "null" => nullable(LogicalType::Uuid),
                _ => LogicalType::Utf8,
            };
            assert_eq!(spec.logical_type, want, "{extension} {}", spec.name);
        }
    }
}

/// `convert` does not measure encodings, so the default one must find repetition.
#[test]
fn uuids_take_little_space() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.he");
    let bytes_per_row = |values: Vec<u128>| {
        let rows = values.len() as f64;
        write_he(
            &path,
            vec![vec![("id", LogicalType::Uuid, LogicalColumn::Uuid(values))]],
        );
        std::fs::metadata(&path).unwrap().len() as f64 / rows
    };
    // Version 4: 122 random bits.
    let version = |v: u128| v & !(0xf << 76 | 0b11 << 62) | 4 << 76 | 0b10 << 62;
    let random = bytes_per_row((0..100_000).map(|i| version(uuid(i))).collect());
    assert!(random < 15.4, "{random}");
    // Version 7: 48 bits are the time in milliseconds.
    let time = |i: u64| u128::from(1_766_000_000_000 + i) << 80;
    let v7 = |i| time(i) | version(uuid(i)) & (u128::MAX >> 48) & !(0xf << 76) | 7 << 76;
    let ordered = bytes_per_row((0..100_000).map(v7).collect());
    assert!(ordered < 9.7, "{ordered}");
    // 3,000 devices, in any order: 12 bits per row and the UUIDs themselves.
    let devices = (0..100_000).map(|i| uuid(uuid(i) as u64 % 3_000));
    let repeated = bytes_per_row(devices.collect());
    assert!(repeated < 2.1, "{repeated}");
}
