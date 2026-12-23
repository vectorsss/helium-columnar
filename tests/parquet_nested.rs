//! Parquet files with nested columns: export, import in chunks of any size,
//! and what happens to the output when a conversion fails.
#![cfg(feature = "cli")]

use std::collections::HashMap;
use std::path::Path;
use std::process::{Command, Output};

use helium::schema::encodings::default_encodings;
use helium::schema::parquet::{ParquetReader, schema_from_parquet_schema, write_parquet};
use helium::{
    CoderRegistry, ColumnData, ColumnSpec, DataType, FieldSpec, HeliumReader, HeliumWriter,
    LogicalColumn, LogicalType, Schema,
};

const I64: LogicalType = LogicalType::Primitive {
    data_type: DataType::I64,
};

fn nullable(inner: LogicalType) -> LogicalType {
    LogicalType::Nullable {
        inner: Box::new(inner),
    }
}

fn list(inner: LogicalType) -> LogicalType {
    LogicalType::List {
        inner: Box::new(inner),
    }
}

fn structure(fields: Vec<(&str, LogicalType)>) -> LogicalType {
    LogicalType::Struct {
        fields: fields
            .into_iter()
            .map(|(name, lt)| FieldSpec::new(name, lt.clone(), default_encodings(&lt)))
            .collect(),
    }
}

fn schema(columns: Vec<(&str, LogicalType)>) -> Schema {
    Schema::new(
        columns
            .into_iter()
            .map(|(name, lt)| ColumnSpec::new(name, lt.clone(), default_encodings(&lt)))
            .collect(),
    )
}

fn ints(values: Vec<i64>) -> LogicalColumn {
    LogicalColumn::Primitive(ColumnData::I64(values))
}

fn some(present: Vec<bool>, value: LogicalColumn) -> LogicalColumn {
    LogicalColumn::Nullable {
        present,
        value: Box::new(value),
    }
}

/// Four rows: a value, null, empty, and values with nulls in them.
fn nested() -> (Schema, HashMap<String, LogicalColumn>) {
    let schema = schema(vec![
        // [[1, null], []], null, [], [null, [2]]
        ("lists", nullable(list(nullable(list(nullable(I64)))))),
        // {"a": 1, "b": 2}, {}, {"": null}, {"a": 3}
        (
            "map",
            LogicalType::Map {
                key: Box::new(LogicalType::Utf8),
                value: Box::new(nullable(I64)),
            },
        ),
        // {x: 1, y: ["p"]}, null, {x: null, y: []}, {x: 4, y: ["", "NA"]}
        (
            "struct",
            nullable(structure(vec![
                ("x", nullable(I64)),
                ("y", list(LogicalType::Utf8)),
            ])),
        ),
        // [{n: 1}, {n: 2}], [], [], [{n: 3}]
        ("structs", list(structure(vec![("n", I64)]))),
    ]);
    let columns = HashMap::from([
        (
            "lists".to_owned(),
            some(
                vec![true, false, true, true],
                LogicalColumn::List {
                    offsets: vec![0, 2, 2, 4],
                    values: Box::new(some(
                        vec![true, true, false, true],
                        LogicalColumn::List {
                            offsets: vec![0, 2, 2, 3],
                            values: Box::new(some(vec![true, false, true], ints(vec![1, 2]))),
                        },
                    )),
                },
            ),
        ),
        (
            "map".to_owned(),
            LogicalColumn::Map {
                offsets: vec![0, 2, 2, 3, 4],
                keys: Box::new(LogicalColumn::Utf8(
                    ["a", "b", "", "a"].map(str::to_owned).to_vec(),
                )),
                values: Box::new(some(vec![true, true, false, true], ints(vec![1, 2, 3]))),
            },
        ),
        (
            "struct".to_owned(),
            some(
                vec![true, false, true, true],
                LogicalColumn::Struct {
                    fields: vec![
                        ("x".into(), some(vec![true, false, true], ints(vec![1, 4]))),
                        (
                            "y".into(),
                            LogicalColumn::List {
                                offsets: vec![0, 1, 1, 3],
                                values: Box::new(LogicalColumn::Utf8(
                                    ["p", "", "NA"].map(str::to_owned).to_vec(),
                                )),
                            },
                        ),
                    ],
                },
            ),
        ),
        (
            "structs".to_owned(),
            LogicalColumn::List {
                offsets: vec![0, 2, 2, 2, 3],
                values: Box::new(LogicalColumn::Struct {
                    fields: vec![("n".into(), ints(vec![1, 2, 3]))],
                }),
            },
        ),
    ]);
    (schema, columns)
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

fn read_he(path: &Path) -> HashMap<String, LogicalColumn> {
    let file = std::fs::File::open(path).unwrap();
    HeliumReader::new(file, &CoderRegistry::default())
        .unwrap()
        .read_all()
        .unwrap()
}

fn convert(from: &Path, to: &Path, more: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_helium"))
        .arg("convert")
        .arg(from)
        .arg("-o")
        .arg(to)
        .args(more)
        .output()
        .unwrap()
}

fn assert_ok(output: Output) {
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{message}");
}

#[test]
fn nested_columns_come_back_in_chunks_of_any_size() {
    let (schema, columns) = nested();
    let file = tempfile::NamedTempFile::new().unwrap();
    write_parquet(&schema, &columns, file.reopen().unwrap()).unwrap();
    for size in [1, 2, 3, 4, usize::MAX] {
        let mut reader = ParquetReader::open(file.path()).unwrap();
        assert_eq!(*reader.schema(), schema);
        let mut start = 0;
        while let Some(chunk) = reader.next_chunk(size).unwrap() {
            for (spec, column) in schema.columns.iter().zip(&chunk.columns) {
                let want = columns[&spec.name].slice(start, chunk.rows).unwrap();
                assert_eq!(*column, want, "{} from row {start}", spec.name);
            }
            start += chunk.rows;
        }
        assert_eq!(start, 4);
    }
}

#[test]
fn only_the_selected_columns_are_read() {
    let (schema, columns) = nested();
    let file = tempfile::NamedTempFile::new().unwrap();
    write_parquet(&schema, &columns, file.reopen().unwrap()).unwrap();
    let mut reader = ParquetReader::open(file.path()).unwrap();
    reader.select(vec![3, 1]).unwrap();
    let chunk = reader.next_chunk(usize::MAX).unwrap().unwrap();
    assert_eq!(
        chunk.columns,
        [&columns["structs"], &columns["map"]].map(Clone::clone)
    );
    assert!(reader.next_chunk(usize::MAX).unwrap().is_none());
    assert!(
        ParquetReader::open(file.path())
            .unwrap()
            .select(vec![4])
            .is_err()
    );
}

#[test]
fn nested_files_convert_both_ways() {
    let dir = tempfile::tempdir().unwrap();
    let (schema, columns) = nested();
    let [he, parquet, back] = ["a.he", "a.parquet", "b.he"].map(|name| dir.path().join(name));
    write_he(&he, &schema, &columns);
    assert_ok(convert(&he, &parquet, &[]));
    assert_ok(convert(&parquet, &back, &[]));
    assert_eq!(read_he(&back), columns);
    assert_ok(convert(&parquet, &back, &["--stripe-rows", "3"]));
    assert_eq!(read_he(&back), columns);
}

#[test]
fn a_file_without_rows_keeps_its_columns() {
    let (schema, columns) = nested();
    let empty: HashMap<_, _> = columns
        .iter()
        .map(|(name, column)| (name.clone(), column.slice(0, 0).unwrap()))
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let [he, parquet, back] = ["a.he", "a.parquet", "b.he"].map(|name| dir.path().join(name));
    write_he(&he, &schema, &empty);
    assert_ok(convert(&he, &parquet, &[]));
    assert_ok(convert(&parquet, &back, &[]));
    assert_eq!(read_he(&back), empty);
}

/// pyarrow wrote this file: a list with a null, `[[None]]`, in a page after one
/// without values.
#[test]
fn pages_without_values_are_skipped() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/parquet_empty_page.parquet");
    let mut reader = ParquetReader::open(&path).unwrap();
    let chunk = reader.next_chunk(usize::MAX).unwrap().unwrap();
    let want = some(
        vec![true],
        LogicalColumn::List {
            offsets: vec![0, 1],
            values: Box::new(some(vec![false], LogicalColumn::Bool(vec![]))),
        },
    );
    assert_eq!(chunk.columns, [want]);
}

/// Text that means null in CSV is only text in Parquet.
#[test]
fn text_stays_text() {
    let dir = tempfile::tempdir().unwrap();
    let schema = schema(vec![("t", nullable(LogicalType::Utf8))]);
    let text = ["", "NA", "null", "NULL"].map(str::to_owned).to_vec();
    let columns = HashMap::from([(
        "t".to_owned(),
        some(
            vec![true, true, false, true, true],
            LogicalColumn::Utf8(text),
        ),
    )]);
    let [parquet, back] = ["a.parquet", "b.he"].map(|name| dir.path().join(name));
    write_parquet(&schema, &columns, std::fs::File::create(&parquet).unwrap()).unwrap();
    assert_ok(convert(&parquet, &back, &[]));
    assert_eq!(read_he(&back), columns);
}

#[test]
fn another_schema_changes_the_types() {
    let dir = tempfile::tempdir().unwrap();
    let from = schema(vec![
        ("n", nullable(I64)),
        (
            "s",
            list(structure(vec![("a", I64), ("t", LogicalType::Utf8)])),
        ),
    ]);
    let columns = HashMap::from([
        ("n".to_owned(), some(vec![true, true], ints(vec![7, 300]))),
        (
            "s".to_owned(),
            LogicalColumn::List {
                offsets: vec![0, 1, 2],
                values: Box::new(LogicalColumn::Struct {
                    fields: vec![
                        ("a".into(), ints(vec![1, 2])),
                        (
                            "t".into(),
                            LogicalColumn::Utf8(vec!["x".into(), "x".into()]),
                        ),
                    ],
                }),
            },
        ),
    ]);
    let [parquet, back, path] =
        ["a.parquet", "b.he", "schema.json"].map(|name| dir.path().join(name));
    write_parquet(&from, &columns, std::fs::File::create(&parquet).unwrap()).unwrap();
    let import = |to: Vec<(&str, LogicalType)>| {
        std::fs::write(&path, schema(to).to_json().unwrap()).unwrap();
        convert(&parquet, &back, &["--schema", path.to_str().unwrap()])
    };

    let dictionary = LogicalType::Dictionary {
        inner: Box::new(LogicalType::Utf8),
    };
    let i16 = LogicalType::Primitive {
        data_type: DataType::I16,
    };
    assert_ok(import(vec![
        // Other order, a field and a column that the file does not have.
        (
            "s",
            list(structure(vec![
                ("t", dictionary),
                ("new", nullable(I64)),
                ("a", LogicalType::Utf8),
            ])),
        ),
        ("n", i16),
        ("new", nullable(LogicalType::Utf8)),
    ]));
    let got = read_he(&back);
    assert_eq!(
        got["n"],
        LogicalColumn::Primitive(ColumnData::I16(vec![7, 300]))
    );
    assert_eq!(
        got["new"],
        some(vec![false, false], LogicalColumn::Utf8(vec![]))
    );
    let LogicalColumn::List { values, .. } = &got["s"] else {
        panic!("{:?}", got["s"]);
    };
    let LogicalColumn::Struct { fields } = values.as_ref() else {
        panic!("{values:?}");
    };
    assert_eq!(
        fields[0].1.clone().materialize_dict_utf8().unwrap(),
        ["x", "x"]
    );
    assert_eq!(fields[1].1, some(vec![false, false], ints(vec![])));
    assert_eq!(
        fields[2].1,
        LogicalColumn::Utf8(vec!["1".into(), "2".into()])
    );

    // 300 does not fit, and a column without nulls must be in the file.
    let u8 = LogicalType::Primitive {
        data_type: DataType::U8,
    };
    assert_ok(import(vec![("n", u8.clone()), ("new", I64)]));
    let got = read_he(&back);
    assert_eq!(got["n"], some(vec![true, true], ints(vec![7, 300])));
    assert_eq!(got["new"], some(vec![false, false], ints(vec![])));
    for wrong in [("n", u8), ("new", I64)] {
        std::fs::write(&path, schema(vec![wrong]).to_json().unwrap()).unwrap();
        let args = ["--schema", path.to_str().unwrap(), "--strict-schema"];
        assert!(!convert(&parquet, &back, &args).status.success());
    }
}

/// Nesting as older programs write it.
#[test]
fn older_list_structures_are_lists() {
    let lt = |field: &str| {
        let message = format!("message m {{ {field} }}");
        let message = parquet::schema::parser::parse_message_type(&message).unwrap();
        let schema = schema_from_parquet_schema(&message).unwrap();
        schema.columns[0].logical_type.clone()
    };
    let i32 = LogicalType::Primitive {
        data_type: DataType::I32,
    };
    let pair = structure(vec![("a", i32.clone()), ("b", i32.clone())]);
    for (field, want) in [
        ("repeated int32 x;", list(i32.clone())),
        (
            "repeated group x { required int32 a; required int32 b; }",
            list(pair.clone()),
        ),
        (
            "optional group x (LIST) { repeated int32 array; }",
            nullable(list(i32.clone())),
        ),
        (
            "optional group x (LIST) { repeated group array { required int32 a; required int32 b; } }",
            nullable(list(pair)),
        ),
        (
            "required group x (LIST) { repeated group array (LIST) { repeated int32 array; } }",
            list(list(i32)),
        ),
        (
            "required int32 x (DECIMAL(5, 2));",
            LogicalType::Decimal128 {
                precision: 5,
                scale: 2,
            },
        ),
    ] {
        assert_eq!(lt(field), want, "{field}");
    }
}

/// Unions become structs with a nullable field per variant.
#[test]
fn unions_become_structs() {
    let numbers = |values: LogicalType| LogicalType::Union {
        variants: vec![("n".into(), I64), ("many".into(), values)],
    };
    let as_struct = |values| structure(vec![("n", nullable(I64)), ("many", nullable(values))]);
    let variants = |tags, n: Vec<i64>, many| LogicalColumn::Union {
        tags,
        variants: vec![("n".into(), ints(n)), ("many".into(), many)],
    };
    let fields = |n, many| LogicalColumn::Struct {
        fields: vec![("n".into(), n), ("many".into(), many)],
    };
    let lists = |offsets, values| LogicalColumn::List {
        offsets,
        values: Box::new(values),
    };

    // {n: 1}, null, {many: []}, {many: [{n: 2}, {many: [3, null]}]}
    let inner = numbers(list(nullable(I64)));
    let from = schema(vec![("u", nullable(numbers(list(inner))))]);
    let to = schema(vec![(
        "u",
        nullable(as_struct(list(as_struct(list(nullable(I64)))))),
    )]);
    let last = || lists(vec![0, 2], some(vec![true, false], ints(vec![3])));
    let present = vec![true, false, true, true];
    let column = some(
        present.clone(),
        variants(
            vec![0, 1, 1],
            vec![1],
            lists(vec![0, 0, 2], variants(vec![0, 1], vec![2], last())),
        ),
    );
    let want = some(
        present,
        fields(
            some(vec![true, false, false], ints(vec![1])),
            some(
                vec![false, true, true],
                lists(
                    vec![0, 0, 2],
                    fields(
                        some(vec![true, false], ints(vec![2])),
                        some(vec![false, true], last()),
                    ),
                ),
            ),
        ),
    );

    let file = tempfile::NamedTempFile::new().unwrap();
    write_parquet(
        &from,
        &HashMap::from([("u".to_owned(), column)]),
        file.reopen().unwrap(),
    )
    .unwrap();
    let mut reader = ParquetReader::open(file.path()).unwrap();
    assert_eq!(
        reader.schema().columns[0].logical_type,
        to.columns[0].logical_type
    );
    let chunk = reader.next_chunk(usize::MAX).unwrap().unwrap();
    assert_eq!(chunk.columns, [want]);

    // A tag without a variant is an error, not a row without a value.
    let bad = HashMap::from([(
        "u".to_owned(),
        some(vec![true], variants(vec![2], vec![], ints(vec![]))),
    )]);
    assert!(write_parquet(&from, &bad, std::io::sink()).is_err());
}

#[test]
fn a_failed_conversion_leaves_the_output_alone() {
    let dir = tempfile::tempdir().unwrap();
    let schema = schema(vec![(
        "u",
        LogicalType::Union {
            variants: vec![("i".into(), nullable(I64)), ("s".into(), LogicalType::Utf8)],
        },
    )]);
    let columns = HashMap::from([(
        "u".to_owned(),
        LogicalColumn::Union {
            tags: vec![0],
            variants: vec![
                ("i".into(), some(vec![true], ints(vec![1]))),
                ("s".into(), LogicalColumn::Utf8(vec![])),
            ],
        },
    )]);
    let he = dir.path().join("a.he");
    write_he(&he, &schema, &columns);
    let old = dir.path().join("old.parquet");
    std::fs::write(&old, "old").unwrap();
    for output in [&old, &dir.path().join("new.parquet")] {
        let result = convert(&he, output, &[]);
        let message = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success());
        assert!(
            message.contains("'u'") && message.contains("Union"),
            "{message}"
        );
    }
    let bad_json = dir.path().join("bad.json");
    std::fs::write(&bad_json, "{\"a\":1}\n{\"a\":").unwrap();
    assert!(
        !convert(&bad_json, &dir.path().join("b.he"), &[])
            .status
            .success()
    );

    assert_eq!(std::fs::read_to_string(&old).unwrap(), "old");
    let mut names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["a.he", "bad.json", "old.parquet"]);
}
