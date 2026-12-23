//! Columns that repeat together, stored as a table of their distinct rows.

use std::collections::HashMap;
use std::io::Cursor;

use helium::schema::encodings::default_encodings;
use helium::{
    CoderRegistry, ColumnData, ColumnSpec, DataType, DateUnit, HeliumError, HeliumReader,
    HeliumWriter, I256, LogicalColumn, LogicalType, Schema, TimeUnit, f16,
};

const ROWS: usize = 3000;

type Columns = Vec<(&'static str, LogicalType, LogicalColumn)>;

/// Which of 40 combinations a row has. They come back in an irregular order.
fn combination(row: usize) -> usize {
    let block = row / 3;
    (block * block + block / 7) % 40
}

fn primitive(data_type: DataType) -> LogicalType {
    LogicalType::Primitive { data_type }
}

fn per_row<T>(value: impl Fn(usize) -> T) -> Vec<T> {
    (0..ROWS).map(|row| value(combination(row))).collect()
}

/// Whether a combination has a value.
type IsThere = fn(usize) -> bool;

/// A column of every type that can be in a group, all repeating together.
fn all_types() -> Columns {
    use LogicalColumn as C;
    use LogicalType as T;
    let text = |c: usize| format!("cell-{}-{}", c, "x".repeat(c % 4));
    let numbers = |values: ColumnData| (primitive(values.data_type()), C::Primitive(values));
    let mut columns: Columns = [
        ("i8", ColumnData::I8(per_row(|c| c as i8 - 20))),
        ("i16", ColumnData::I16(per_row(|c| c as i16 * -300))),
        ("i32", ColumnData::I32(per_row(|c| c as i32 * -70_000))),
        ("i64", ColumnData::I64(per_row(|c| c as i64 * -(1 << 40)))),
        ("u8", ColumnData::U8(per_row(|c| c as u8))),
        ("u16", ColumnData::U16(per_row(|c| c as u16 * 1000))),
        ("u32", ColumnData::U32(per_row(|c| c as u32 * 100_000_000))),
        ("u64", ColumnData::U64(per_row(|c| u64::MAX - c as u64))),
        ("f16", ColumnData::F16(per_row(|c| f16::from_f32(c as f32)))),
        ("f32", ColumnData::F32(per_row(|c| c as f32 / 7.0))),
        // Not NaN, which is not equal to itself; see `floats_keep_their_bits`.
        ("f64", ColumnData::F64(per_row(|c| 16.3 + c as f64 / 1e4))),
    ]
    .into_iter()
    .map(|(name, values)| {
        let (lt, column) = numbers(values);
        (name, lt, column)
    })
    .collect();
    let dictionary = |inner| T::Dictionary {
        inner: Box::new(inner),
    };
    let ticks = || per_row(|c| 1_700_000_000_000 + c as i64 * 977);
    let unit = TimeUnit::Millis;
    columns.extend([
        ("utf8", T::Utf8, C::Utf8(per_row(text))),
        (
            "binary",
            T::Binary,
            C::Binary(per_row(|c| vec![c as u8; c % 6])),
        ),
        ("bool", T::Bool, C::Bool(per_row(|c| c % 3 == 0))),
        (
            "decimal128",
            T::Decimal128 {
                precision: 38,
                scale: 2,
            },
            C::Decimal128 {
                values: per_row(|c| (c as i128 - 20) << 90),
            },
        ),
        (
            "decimal256",
            T::Decimal256 {
                precision: 76,
                scale: 2,
            },
            C::Decimal256 {
                values: per_row(|c| I256::from((c as i128 - 20) << 90)),
            },
        ),
        (
            "date32",
            T::Date {
                unit: DateUnit::Days,
            },
            C::Date32 {
                values: per_row(|c| 19_000 + c as i32),
            },
        ),
        (
            "date64",
            T::Date {
                unit: DateUnit::Millis,
            },
            C::Date64 {
                values: per_row(|c| 86_400_000 * c as i64),
            },
        ),
        (
            "datetime",
            T::Datetime {
                unit,
                timezone: Some("UTC".into()),
            },
            C::Datetime { values: ticks() },
        ),
        (
            "time",
            T::Time { unit },
            C::Time {
                values: per_row(|c| c as i64 * 1000),
            },
        ),
        (
            "duration",
            T::Duration { unit },
            C::Duration { values: ticks() },
        ),
        ("uuid", T::Uuid, C::Uuid(per_row(|c| (c as u128) << 77))),
        (
            "dict",
            dictionary(T::Utf8),
            C::dict_encode_utf8(per_row(text)),
        ),
        (
            "dict_numbers",
            dictionary(primitive(DataType::I64)),
            C::dict_encode_primitive(ColumnData::I64(per_row(|c| c as i64))).unwrap(),
        ),
    ]);
    // Null in every fifth combination, never, and always.
    let nullable: [(&str, IsThere); 3] = [
        ("sometimes", |c| c % 5 != 0),
        ("present", |_| true),
        ("null", |_| false),
    ];
    for (name, is_there) in nullable {
        let there = |row: &usize| is_there(combination(*row));
        let values = (0..ROWS).filter(there).map(|row| text(combination(row)));
        columns.push((
            name,
            T::Nullable {
                inner: Box::new(T::Utf8),
            },
            C::Nullable {
                present: per_row(is_there),
                value: Box::new(C::Utf8(values.collect())),
            },
        ));
    }
    columns
}

/// A column that is not in any group.
fn row_numbers() -> (&'static str, LogicalType, LogicalColumn) {
    let values = (0..ROWS as i64).map(|x| x * x % 1009).collect();
    (
        "alone",
        primitive(DataType::I64),
        LogicalColumn::Primitive(ColumnData::I64(values)),
    )
}

fn schema(columns: &Columns, groups: &[Vec<&str>]) -> Schema {
    let spec = |(name, lt, _): &(&str, LogicalType, LogicalColumn)| {
        ColumnSpec::new(*name, lt.clone(), default_encodings(lt))
    };
    let names = |group: &Vec<&str>| group.iter().map(|&name| name.to_owned()).collect();
    Schema::new(columns.iter().map(spec).collect())
        .with_column_groups(groups.iter().map(names).collect())
}

fn writer(columns: &Columns, groups: &[Vec<&str>]) -> HeliumWriter<Cursor<Vec<u8>>> {
    let sink = Cursor::new(Vec::new());
    HeliumWriter::new(sink, schema(columns, groups), &CoderRegistry::default()).unwrap()
}

/// Write `columns` in stripes of `stripe` rows.
fn write(columns: &Columns, groups: &[Vec<&str>], stripe: usize) -> Vec<u8> {
    let mut writer = writer(columns, groups);
    let rows = columns[0].2.row_count();
    for start in (0..rows).step_by(stripe) {
        let len = stripe.min(rows - start);
        let columns = columns.iter();
        let part = columns.map(|(name, _, c)| (*name, move || c.slice(start, len)));
        writer.write_columns(part.collect()).unwrap();
        writer.finish_stripe().unwrap();
    }
    writer.finish().unwrap().into_inner()
}

fn open(bytes: &[u8]) -> HeliumReader<Cursor<&[u8]>> {
    HeliumReader::new(Cursor::new(bytes), &CoderRegistry::default()).unwrap()
}

/// Every type comes back, for the whole file and stripe by stripe, and the files are
/// smaller.
#[test]
fn every_type_comes_back() {
    let mut columns = all_types();
    let names: Vec<&str> = columns.iter().map(|c| c.0).collect();
    columns.insert(4, row_numbers());
    for stripe in [ROWS, 700] {
        let plain = write(&columns, &[], stripe);
        let grouped = write(&columns, std::slice::from_ref(&names), stripe);
        assert_eq!((plain[7], grouped[7]), (0, 2));
        assert!(grouped.len() < plain.len());
        let mut reader = open(&grouped);
        let groups = reader.stripe_column_groups(0);
        assert_eq!(groups, [(names.clone(), 40)]);
        for (name, lt, want) in &columns {
            let read = reader.read_column(name).unwrap();
            // Joining the stripes of a dictionary may order its values in another way.
            if !matches!(lt, LogicalType::Dictionary { .. }) || stripe == ROWS {
                assert_eq!(read, *want, "{name}");
            }
            for (i, start) in (0..ROWS).step_by(stripe).enumerate() {
                let want = want.slice(start, stripe.min(ROWS - start)).unwrap();
                let read = reader.read_column_at_stripe(name, i).unwrap();
                assert_eq!(read, want, "{name}, stripe {i}");
            }
        }
        // Everything in the body is accounted for.
        let columns: u64 = reader.column_byte_sizes().iter().map(|(_, n)| n).sum();
        let used = columns + reader.group_bytes() - reader.shared_bytes();
        assert_eq!(used, reader.region_sizes().1);
    }
}

/// NaNs with other bits and negative zero are other values.
#[test]
fn floats_keep_their_bits() {
    let special = [
        f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001),
        0.0,
        -0.0,
        f64::NEG_INFINITY,
    ];
    let floats = per_row(|c| special[c % 5]);
    let text = LogicalColumn::Utf8(per_row(|c| format!("combination {c}")));
    let columns = vec![
        (
            "f",
            primitive(DataType::F64),
            LogicalColumn::Primitive(ColumnData::F64(floats.clone())),
        ),
        ("t", LogicalType::Utf8, text),
    ];
    let mut encoded = schema(&columns, &[vec!["f", "t"]]);
    // The default for floats may choose a layout by value; this one keeps all bits.
    encoded.columns[0].encodings = vec![vec![helium::CoderSpec::new("pcodec")]];
    let sink = Cursor::new(Vec::new());
    let mut writer = HeliumWriter::new(sink, encoded, &CoderRegistry::default()).unwrap();
    for (name, _, column) in &columns {
        writer.write_column(name, column.clone()).unwrap();
    }
    let bytes = writer.finish().unwrap().into_inner();
    let mut reader = open(&bytes);
    assert_eq!(reader.stripe_column_groups(0).len(), 1);
    let LogicalColumn::Primitive(ColumnData::F64(read)) = reader.read_column("f").unwrap() else {
        panic!("not floats");
    };
    let bits = |v: &[f64]| -> Vec<u64> { v.iter().map(|x| x.to_bits()).collect() };
    assert_eq!(bits(&read), bits(&floats));
}

/// The statistics and filters of a column do not depend on how it is stored.
#[test]
fn statistics_describe_the_whole_column() {
    let columns = all_types();
    let names: Vec<&str> = columns.iter().map(|c| c.0).collect();
    let files = [
        write(&columns, &[], 1000),
        write(&columns, std::slice::from_ref(&names), 1000),
    ];
    let [mut plain, mut grouped] = files.each_ref().map(|bytes| open(bytes));
    for name in names {
        for stripe in 0..3 {
            let [a, b] = [&plain, &grouped].map(|r| r.stripe_column_stats(stripe, name).unwrap());
            assert_eq!(format!("{a:?}"), format!("{b:?}"), "{name}");
            let [a, b] =
                [&mut plain, &mut grouped].map(|r| r.stripe_column_filter(stripe, name).unwrap());
            assert_eq!(format!("{a:?}"), format!("{b:?}"), "{name}");
        }
    }
}

/// `write_column` gives the same file as `write_columns`, and a group may be spread
/// over other columns.
#[test]
fn the_way_of_writing_does_not_matter() {
    let mut columns = all_types();
    columns.insert(3, row_numbers());
    let groups = [vec!["utf8", "i8", "f64"], vec!["sometimes", "i64"]];
    let together = write(&columns, &groups, ROWS);
    let mut writer = writer(&columns, &groups);
    for (name, _, column) in &columns {
        writer.write_column(name, column.clone()).unwrap();
    }
    assert!(writer.finish().unwrap().into_inner() == together);
    let reader = open(&together);
    let groups: Vec<_> = reader.stripe_column_groups(0);
    assert_eq!(
        groups,
        [
            (vec!["utf8", "i8", "f64"], 40),
            (vec!["sometimes", "i64"], 40)
        ]
    );
}

/// A group is left out where it does not help, and the data is then the same as without.
#[test]
fn useless_groups_are_not_used() {
    let numbers = |f: fn(usize) -> i64, rows: usize| {
        LogicalColumn::Primitive(ColumnData::I64((0..rows).map(f).collect()))
    };
    let i64s = || primitive(DataType::I64);
    for rows in [0, 1, ROWS] {
        let columns = vec![
            // Two columns with few values, but all combinations of them.
            ("a", i64s(), numbers(|x| (x * x / 7 % 13) as i64, rows)),
            ("b", i64s(), numbers(|x| (x * x / 11 % 17) as i64, rows)),
            // Different in every row.
            ("c", i64s(), numbers(|x| x as i64, rows)),
            ("d", i64s(), numbers(|x| -(x as i64), rows)),
        ];
        let write = |groups: &[Vec<&str>]| {
            let mut writer = writer(&columns, groups);
            for (name, _, column) in &columns {
                writer.write_column(name, column.clone()).unwrap();
            }
            writer.finish().unwrap().into_inner()
        };
        let (plain, grouped) = (write(&[]), write(&[vec!["a", "b"], vec!["c", "d"]]));
        assert_eq!(grouped[7], 0);
        // Only the schema has the names of the groups.
        let body = |bytes: &[u8]| {
            let (header, body, _) = open(bytes).region_sizes();
            bytes[header as usize..][..body as usize].to_vec()
        };
        assert!(body(&plain) == body(&grouped));
    }

    // Used in the first stripe only.
    let mixed = vec![
        (
            "a",
            i64s(),
            numbers(
                |x| {
                    if x < 1000 {
                        combination(x) as i64
                    } else {
                        x as i64
                    }
                },
                2000,
            ),
        ),
        (
            "b",
            i64s(),
            numbers(
                |x| {
                    if x < 1000 {
                        combination(x) as i64 * 7919 % 1013
                    } else {
                        x as i64 * 3
                    }
                },
                2000,
            ),
        ),
    ];
    let bytes = write(&mixed, &[vec!["a", "b"]], 1000);
    let mut reader = open(&bytes);
    let used = [0, 1].map(|stripe| reader.stripe_column_groups(stripe).len());
    assert_eq!(used, [1, 0]);
    for (name, _, want) in &mixed {
        assert_eq!(reader.read_column(name).unwrap(), *want);
    }
}

/// A slice keeps the groups of its columns, and has no flag if there are none.
#[test]
fn slices_keep_groups() {
    let mut columns = all_types();
    columns.push(row_numbers());
    let bytes = write(&columns, &[vec!["utf8", "i8", "sometimes"]], 1000);
    let by_name: HashMap<_, _> = columns.iter().map(|(n, _, c)| (*n, c)).collect();
    for (names, flags, group) in [
        (
            vec!["sometimes", "alone", "utf8"],
            2,
            vec!["utf8", "sometimes"],
        ),
        (vec!["i8"], 2, vec!["i8"]),
        (vec!["alone", "f64"], 0, vec![]),
    ] {
        let slice = open(&bytes)
            .project_to(&names, Cursor::new(Vec::new()), &CoderRegistry::default())
            .unwrap()
            .into_inner();
        assert_eq!(slice[7], flags);
        let mut reader = open(&slice);
        let groups = reader.stripe_column_groups(1);
        assert_eq!(groups.first().map_or(vec![], |g| g.0.clone()), group);
        for name in names {
            assert_eq!(reader.read_column(name).unwrap(), *by_name[name], "{name}");
        }
    }
}

/// Files in catalog mode can have groups too.
#[test]
fn groups_work_with_a_catalog() {
    let columns = all_types();
    let schema = schema(&columns, &[vec!["utf8", "i8"]]);
    let registry = CoderRegistry::default();
    let hash = helium::schema_hash(&schema).unwrap();
    let sink = Cursor::new(Vec::new());
    let mut writer = HeliumWriter::with_catalog_ref(sink, schema.clone(), hash, &registry).unwrap();
    for (name, _, column) in &columns {
        writer.write_column(name, column.clone()).unwrap();
    }
    let bytes = writer.finish().unwrap().into_inner();
    assert_eq!(bytes[7], 3);
    let resolve = |_: &blake3::Hash| Ok(schema.clone());
    let mut reader =
        HeliumReader::new_with_resolver(Cursor::new(&bytes), &registry, resolve).unwrap();
    assert_eq!(reader.stripe_column_groups(0).len(), 1);
    for (name, _, want) in &columns {
        assert_eq!(reader.read_column(name).unwrap(), *want, "{name}");
    }
}

#[test]
fn wrong_groups_are_errors() {
    let mut columns = all_types();
    let list = LogicalType::List {
        inner: Box::new(LogicalType::Utf8),
    };
    let values = LogicalColumn::List {
        offsets: vec![0; ROWS + 1],
        values: Box::new(LogicalColumn::Utf8(vec![])),
    };
    columns.push(("list", list, values));
    for (groups, column, reason) in [
        (vec![vec!["i8", "nope"]], "nope", "not in the schema"),
        (vec![vec!["i8", "i16"], vec!["i8", "u8"]], "i8", "twice"),
        (vec![vec!["i8", "i8"]], "i8", "twice"),
        (vec![vec!["i8", "list"]], "list", "nested"),
        (vec![vec!["i8"]], "i8", "at least two"),
        (vec![vec![]], "", "at least two"),
    ] {
        let error = schema(&columns, &groups).validate().unwrap_err();
        match error {
            HeliumError::Schema {
                column: c,
                reason: r,
            } => assert!(c == column && r.contains(reason), "{c}: {r}"),
            other => panic!("{other}"),
        }
    }

    // A group that waits for a column is reported when the stripe ends.
    let mut writer = writer(&columns, &[vec!["i8", "i16"]]);
    for (name, _, column) in columns.iter().filter(|c| c.0 != "i16") {
        writer.write_column(name, column.clone()).unwrap();
    }
    let twice = writer.write_column("i8", columns[0].2.clone()).unwrap_err();
    assert!(twice.to_string().contains("twice"), "{twice}");
    let missing = writer.finish_stripe().unwrap_err();
    assert!(missing.to_string().contains("'i16'"), "{missing}");
}

/// Changed row numbers are found by their checksum.
#[test]
fn damaged_row_numbers_are_found() {
    let columns = all_types();
    let names: Vec<&str> = columns.iter().map(|c| c.0).collect();
    let mut bytes = write(&columns, &[names], ROWS);
    // They are the first thing in the body.
    let (header, _, _) = open(&bytes).region_sizes();
    bytes[header as usize + 5] ^= 1;
    let error = open(&bytes).read_column("i8").unwrap_err().to_string();
    assert!(error.contains("column group"), "{error}");
}

#[cfg(feature = "cli")]
#[test]
fn the_cli_writes_and_shows_groups() {
    use std::process::Command;
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_helium"))
            .current_dir(dir.path())
            .args(args)
            .output()
            .unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        (
            output.status.success(),
            text(&output.stdout) + &text(&output.stderr),
        )
    };
    let mut csv = String::from("operator,cell,power\n");
    for row in 0..ROWS {
        let c = combination(row);
        let power = row * row % 97;
        csv += &format!("op{},{},{power}\n", c % 4, c * 7919 % 100_003);
    }
    std::fs::write(dir.path().join("a.csv"), &csv).unwrap();
    let convert = ["convert", "a.csv", "-o", "a.he", "--stripe-rows", "1000"];
    let (ok, message) = run(&[&convert[..], &["--group", "operator,cell"]].concat());
    assert!(ok, "{message}");
    let (ok, stats) = run(&["stats", "a.he"]);
    assert!(
        ok && stats.contains("operator, cell (in 3 of 3 stripes)"),
        "{stats}"
    );
    let (ok, message) = run(&["convert", "a.he", "-o", "b.csv"]);
    assert!(ok, "{message}");
    assert_eq!(
        std::fs::read_to_string(dir.path().join("b.csv")).unwrap(),
        csv
    );

    // A misspelled name leaves the output alone.
    let before = std::fs::read(dir.path().join("a.he")).unwrap();
    let (ok, message) = run(&[&convert[..], &["--group", "operator,sell"]].concat());
    assert!(!ok && message.contains("'sell'"), "{message}");
    assert!(std::fs::read(dir.path().join("a.he")).unwrap() == before);
}

/// Choosing the groups once is enough: they are in the schema, which can be stored and
/// used for other files.
#[cfg(feature = "cli")]
#[test]
fn groups_are_reused_with_the_schema() {
    use std::process::Command;
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_helium"));
        let output = command.current_dir(dir.path()).args(args).output().unwrap();
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{message}");
    };
    // Two files of the same kind with other values.
    for (name, seed) in [("a.csv", 7919), ("b.csv", 104_729)] {
        let mut random: u64 = seed;
        let mut csv = String::from("operator,cell,power,constant\n");
        for row in 0..ROWS {
            random = random * 48_271 % 0x7fff_ffff;
            let c = random % 40;
            let (cell, power) = (c * seed % 100_003, row * row % 97);
            csv += &format!("op{},{cell},{power},1\n", c % 4);
        }
        std::fs::write(dir.path().join(name), csv).unwrap();
    }
    run(&["optimize-schema", "a.csv", "--out", "s.json"]);
    run(&["convert", "a.csv", "-o", "a.he", "--optimize"]);
    run(&["convert", "b.csv", "-o", "b.he", "--schema", "s.json"]);
    run(&["convert", "b.he", "-o", "back.csv"]);
    let read = |name: &str| std::fs::read(dir.path().join(name)).unwrap();
    assert!(read("back.csv") == read("b.csv"));
    let schema = Schema::from_json(&read("s.json")).unwrap();
    assert_eq!(schema.column_groups, [["operator", "cell"]]);
    for name in ["a.he", "b.he"] {
        let bytes = read(name);
        let reader = open(&bytes);
        assert_eq!(*reader.schema(), schema);
        assert_eq!(
            reader.stripe_column_groups(0),
            [(vec!["operator", "cell"], 40)]
        );
    }

    // Other groups, given by hand, replace them.
    run(&[
        "convert",
        "b.csv",
        "-o",
        "c.he",
        "--schema",
        "s.json",
        "--group",
        "cell,constant",
    ]);
    assert_eq!(
        open(&read("c.he")).schema().column_groups,
        [["cell", "constant"]]
    );
}
