//! Tests for the `Bool` type: the schema JSON, one U8 leaf, reading back every type that
//! can contain it, statistics, and conversion to and from JSON, Avro and Parquet.

use std::io::Cursor;

use helium::schema::encodings::default_encodings;
#[cfg(feature = "schema-avro")]
use helium::schema::{read_avro_data, write_avro_data};
use helium::{
    CoderRegistry, ColumnSpec, DataType, HeliumReader, HeliumWriter, LogicalColumn, LogicalType,
    MinMaxValue, Schema,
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

/// Write one stripe per column in `stripes`.
fn write(lt: &LogicalType, stripes: &[LogicalColumn]) -> Vec<u8> {
    let schema = Schema::new(vec![ColumnSpec::new(
        "b",
        lt.clone(),
        default_encodings(lt),
    )]);
    let registry = CoderRegistry::default();
    let mut buf = Cursor::new(Vec::new());
    let mut writer = HeliumWriter::new(&mut buf, schema, &registry).unwrap();
    for (i, stripe) in stripes.iter().enumerate() {
        if i > 0 {
            writer.finish_stripe().unwrap();
        }
        writer.write_column("b", stripe.clone()).unwrap();
    }
    writer.finish().unwrap();
    buf.into_inner()
}

#[test]
fn schema_json_is_frozen() {
    let json = serde_json::to_string(&LogicalType::Bool).unwrap();
    assert_eq!(json, r#"{"kind":"bool"}"#);
    assert_eq!(
        serde_json::from_str::<LogicalType>(&json).unwrap(),
        LogicalType::Bool
    );
    let min = serde_json::to_string(&MinMaxValue::Bool(false)).unwrap();
    assert_eq!(min, r#"{"kind":"bool","value":false}"#);

    let leaves = LogicalType::Bool.physical_fields();
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0].role, "values");
    assert_eq!(leaves[0].data_type, DataType::U8);
}

#[test]
fn stripes_are_read_one_by_one_and_together() {
    let plain = |v: &[bool]| LogicalColumn::Bool(v.to_vec());
    let with_nulls = |present: &[bool], v: &[bool]| LogicalColumn::Nullable {
        present: present.to_vec(),
        value: Box::new(plain(v)),
    };
    let lists = |offsets: &[u32], v: &[bool]| LogicalColumn::List {
        offsets: offsets.to_vec(),
        values: Box::new(plain(v)),
    };
    let dictionary = |indices: &[u32], v: &[bool]| LogicalColumn::Dictionary {
        dictionary: Box::new(plain(v)),
        indices: indices.to_vec(),
    };
    let long: Vec<bool> = (0..5000).map(|i| i % 7 == 0).collect();
    let both = [vec![true, false], long.clone()].concat();
    let cases = [
        (
            LogicalType::Bool,
            [plain(&[true, false]), plain(&long)],
            plain(&both),
        ),
        (
            LogicalType::Bool,
            [plain(&[]), plain(&[true])],
            plain(&[true]),
        ),
        (
            nullable(LogicalType::Bool),
            [
                with_nulls(&[false, true, true], &[true, false]),
                with_nulls(&[false, false], &[]),
            ],
            with_nulls(&[false, true, true, false, false], &[true, false]),
        ),
        (
            list(LogicalType::Bool),
            [
                lists(&[0, 2, 2], &[true, false]),
                lists(&[0, 0, 1], &[false]),
            ],
            lists(&[0, 2, 2, 2, 3], &[true, false, false]),
        ),
        (
            LogicalType::Dictionary {
                inner: Box::new(LogicalType::Bool),
            },
            [
                dictionary(&[1, 0, 1], &[true, false]),
                dictionary(&[0], &[true]),
            ],
            dictionary(&[1, 0, 1, 2], &[true, false, true]),
        ),
    ];
    let registry = CoderRegistry::default();
    for (lt, stripes, merged) in cases {
        let bytes = write(&lt, &stripes);
        let mut reader = HeliumReader::new(Cursor::new(bytes), &registry).unwrap();
        for (i, stripe) in stripes.iter().enumerate() {
            assert_eq!(&reader.read_column_at_stripe("b", i).unwrap(), stripe);
        }
        assert_eq!(reader.read_column("b").unwrap(), merged);
    }
}

#[test]
fn slice_keeps_the_rows() {
    let col = LogicalColumn::Bool(vec![true, false, false, true]);
    assert_eq!(
        col.slice(1, 3).unwrap(),
        LogicalColumn::Bool(vec![false, false, true])
    );
}

/// `U8` columns used to become Avro booleans, so that 5 was read back as 1.
#[cfg(feature = "schema-avro")]
#[test]
fn small_integers_stay_integers_in_avro() {
    let u8s = LogicalType::Primitive {
        data_type: DataType::U8,
    };
    let schema = Schema::new(vec![
        ColumnSpec::new("n", u8s.clone(), default_encodings(&u8s)),
        ColumnSpec::new(
            "b",
            LogicalType::Bool,
            default_encodings(&LogicalType::Bool),
        ),
    ]);
    let columns = [
        (
            "n".to_string(),
            LogicalColumn::Primitive(helium::ColumnData::U8(vec![0, 5, 255])),
        ),
        (
            "b".to_string(),
            LogicalColumn::Bool(vec![true, false, true]),
        ),
    ]
    .into();
    let file = tempfile::NamedTempFile::new().unwrap();
    write_avro_data(file.path(), &schema, &columns).unwrap();
    let (schema, back) = read_avro_data(file.path()).unwrap();
    assert_eq!(
        back["n"],
        LogicalColumn::Primitive(helium::ColumnData::I32(vec![0, 5, 255]))
    );
    assert_eq!(back["b"], columns["b"]);
    assert_eq!(schema.columns[1].logical_type, LogicalType::Bool);
}

#[cfg(feature = "cli")]
mod convert {
    use std::path::Path;

    use assert_cmd::Command;
    use tempfile::TempDir;

    fn convert(from: &Path, to: &Path) {
        Command::cargo_bin("helium")
            .unwrap()
            .arg("convert")
            .arg(from)
            .arg("-o")
            .arg(to)
            .assert()
            .success();
    }

    /// Convert to each format in turn and back to `.he`, and return the final JSON.
    fn through(json: &str, formats: &[&str]) -> Vec<serde_json::Value> {
        let dir = TempDir::new().unwrap();
        let path = |name: &str| dir.path().join(name);
        std::fs::write(path("0.json"), json).unwrap();
        convert(&path("0.json"), &path("0.he"));
        for (i, format) in formats.iter().enumerate() {
            let other = path(&format!("{i}.{format}"));
            convert(&path(&format!("{i}.he")), &other);
            convert(&other, &path(&format!("{}.he", i + 1)));
        }
        convert(&path(&format!("{}.he", formats.len())), &path("out.json"));
        parse(&std::fs::read_to_string(path("out.json")).unwrap())
    }

    fn parse(ndjson: &str) -> Vec<serde_json::Value> {
        ndjson
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    #[test]
    fn json_and_avro_keep_booleans() {
        let json = r#"{"flag":true,"maybe":null,"list":[true,false],"in":{"b":false},"n":1}
{"flag":false,"maybe":true,"list":[],"in":{"b":true},"n":0}
{"flag":true,"maybe":false,"list":[false],"in":{"b":true},"n":300}
"#;
        assert_eq!(through(json, &[]), parse(json));
        assert_eq!(through(json, &["avro"]), parse(json));
    }

    #[test]
    fn parquet_keeps_booleans() {
        let json = r#"{"flag":true,"maybe":null}
{"flag":false,"maybe":true}
{"flag":true,"maybe":false}
"#;
        assert_eq!(through(json, &["parquet", "avro"]), parse(json));
    }

    /// Numbers used to go to the variant for booleans, which had an integer type.
    #[test]
    fn mixed_types_find_their_variant() {
        let json = "{\"x\":true}\n{\"x\":300}\n{\"x\":\"a\"}\n";
        let expected =
            "{\"x\":{\"bool\":true}}\n{\"x\":{\"int\":300}}\n{\"x\":{\"string\":\"a\"}}\n";
        assert_eq!(through(json, &[]), parse(expected));
        assert_eq!(through(json, &["avro"]).len(), 3);
    }
}
