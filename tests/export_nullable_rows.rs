//! Row-oriented export (CSV / JSON / Avro) of columns whose values are stored
//! compacted: `Nullable` keeps only present rows and `Union` keeps each
//! variant's rows separately, so every exported row needs a rank lookup.
#![cfg(all(
    feature = "schema-avro",
    feature = "schema-csv",
    feature = "schema-json"
))]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use helium::schema::csv::write_csv;
use helium::schema::json::write_json;
use helium::schema::{read_avro_data, write_avro_data};
use helium::{ColumnData, ColumnSpec, DataType, FieldSpec, LogicalColumn, LogicalType, Schema};

fn i64_type() -> LogicalType {
    LogicalType::Primitive {
        data_type: DataType::I64,
    }
}

fn nullable(inner: LogicalType) -> LogicalType {
    LogicalType::Nullable {
        inner: Box::new(inner),
    }
}

fn one_column(
    name: &str,
    lt: LogicalType,
    col: LogicalColumn,
) -> (Schema, HashMap<String, LogicalColumn>) {
    let leaves = lt.physical_fields().len();
    let schema = Schema::new(vec![ColumnSpec::new(
        name.to_string(),
        lt,
        vec![vec![]; leaves],
    )]);
    (schema, HashMap::from([(name.to_string(), col)]))
}

fn csv_lines(schema: &Schema, cols: &HashMap<String, LogicalColumn>) -> Vec<String> {
    let mut out = Vec::new();
    write_csv(schema, cols, &mut out).unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect()
}

fn json_rows(schema: &Schema, cols: &HashMap<String, LogicalColumn>) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    write_json(schema, cols, &mut out).unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Export to Avro and read the file back.
fn avro_round_trip(schema: &Schema, cols: &HashMap<String, LogicalColumn>) -> LogicalColumn {
    let file = tempfile::NamedTempFile::new().unwrap();
    write_avro_data(file.path(), schema, cols).unwrap();
    let (_, mut back) = read_avro_data(file.path()).unwrap();
    back.remove(&schema.columns[0].name).unwrap()
}

/// `(present, compacted values, expected per-row value)` with irregular gaps
/// and enough rows to cross any block boundary an index might use.
fn sparse(rows: usize) -> (Vec<bool>, Vec<i64>, Vec<Option<i64>>) {
    let expected: Vec<Option<i64>> = (0..rows)
        .map(|i| (i % 3 != 0 && i % 7 != 2).then_some(i as i64 * 10))
        .collect();
    let present = expected.iter().map(Option::is_some).collect();
    let values = expected.iter().flatten().copied().collect();
    (present, values, expected)
}

#[test]
fn nullable_rows_map_to_their_own_values() {
    let (present, values, expected) = sparse(1000);
    let (schema, cols) = one_column(
        "v",
        nullable(i64_type()),
        LogicalColumn::Nullable {
            present,
            value: Box::new(LogicalColumn::Primitive(ColumnData::I64(values))),
        },
    );

    let lines = csv_lines(&schema, &cols);
    let rows = json_rows(&schema, &cols);
    assert_eq!(rows.len(), expected.len());
    for (i, want) in expected.iter().enumerate() {
        // A lone empty CSV field is written as `""`.
        let cell = lines[i + 1].trim_matches('"');
        assert_eq!(
            cell,
            want.map(|v| v.to_string()).unwrap_or_default(),
            "csv row {i}"
        );
        assert_eq!(rows[i]["v"].as_i64(), *want, "json row {i}");
    }
    assert_eq!(avro_round_trip(&schema, &cols), cols["v"]);
}

#[test]
fn union_rows_map_to_their_own_variant_values() {
    let tags: Vec<u8> = (0..1000u32)
        .map(|i| u8::from(i % 5 == 1 || i % 11 == 3))
        .collect();
    let ints: Vec<i64> = (0..1000).filter(|&i| tags[i as usize] == 0).collect();
    let strs: Vec<String> = (0..1000)
        .filter(|&i| tags[i] == 1)
        .map(|i| format!("s{i}"))
        .collect();
    let (schema, cols) = one_column(
        "u",
        LogicalType::Union {
            variants: vec![("i".into(), i64_type()), ("s".into(), LogicalType::Utf8)],
        },
        LogicalColumn::Union {
            tags: tags.clone(),
            variants: vec![
                ("i".into(), LogicalColumn::Primitive(ColumnData::I64(ints))),
                ("s".into(), LogicalColumn::Utf8(strs)),
            ],
        },
    );
    for (i, row) in json_rows(&schema, &cols).iter().enumerate() {
        let want = if tags[i] == 0 {
            serde_json::json!({ "i": i })
        } else {
            serde_json::json!({ "s": format!("s{i}") })
        };
        assert_eq!(row["u"], want, "row {i}");
    }

    let LogicalColumn::Union {
        tags: back,
        variants,
    } = avro_round_trip(&schema, &cols)
    else {
        panic!("expected a union column");
    };
    let LogicalColumn::Union { variants: want, .. } = &cols["u"] else {
        unreachable!("built as a union above");
    };
    assert_eq!(back, tags);
    // Avro names union branches by type, so compare the values only.
    for ((_, got), (_, want)) in variants.iter().zip(want) {
        assert_eq!(got, want);
    }
}

/// `outer: Nullable<Struct { inner: Nullable<Struct { x }> }>` flattens to one
/// CSV column. The inner bitmap is indexed by *compacted* outer rows.
#[test]
fn csv_nested_nullable_structs_respect_both_levels() {
    let inner = LogicalColumn::Nullable {
        present: vec![true, false, true],
        value: Box::new(LogicalColumn::Struct {
            fields: vec![(
                "x".into(),
                LogicalColumn::Primitive(ColumnData::I64(vec![10, 30])),
            )],
        }),
    };
    let outer = LogicalColumn::Nullable {
        // Logical rows:  null, inner x=10, null, inner null, inner x=30
        present: vec![false, true, false, true, true],
        value: Box::new(LogicalColumn::Struct {
            fields: vec![("inner".into(), inner)],
        }),
    };
    let inner_type = nullable(LogicalType::Struct {
        fields: vec![FieldSpec::new("x", i64_type(), vec![vec![]])],
    });
    let outer_type = nullable(LogicalType::Struct {
        fields: vec![FieldSpec::new("inner", inner_type, vec![vec![]; 2])],
    });
    let (schema, cols) = one_column("outer", outer_type, outer);
    let cells: Vec<String> = csv_lines(&schema, &cols)
        .iter()
        .map(|l| l.trim_matches('"').to_string())
        .collect();
    assert_eq!(cells, ["outer.inner.x", "", "10", "", "", "30"]);
}

/// Exporting must stay linear in the row count. With a per-row scan of the
/// bitmap this size needs ~10^11 steps, so the generous limit still separates
/// the two by orders of magnitude even in an unoptimised build.
#[test]
fn nullable_export_is_linear() {
    let rows = 500_000;
    let (present, values, _) = sparse(rows);
    let (schema, cols) = one_column(
        "v",
        nullable(i64_type()),
        LogicalColumn::Nullable {
            present,
            value: Box::new(LogicalColumn::Primitive(ColumnData::I64(values))),
        },
    );
    let start = Instant::now();
    write_csv(&schema, &cols, std::io::sink()).unwrap();
    write_json(&schema, &cols, std::io::sink()).unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    write_avro_data(file.path(), &schema, &cols).unwrap();
    let took = start.elapsed();
    assert!(
        took < Duration::from_secs(60),
        "export of {rows} rows took {took:?}"
    );
}
