//! `HeliumWriter::write_columns` must behave like `write_column` for each column.

use std::io::Cursor;

use helium::optimizer::Optimizer;
use helium::{
    CoderRegistry, ColumnData, HeliumError, HeliumReader, HeliumWriter, LogicalColumn, LogicalType,
    Result, Schema,
};

const STRIPES: usize = 3;

type Column = (String, LogicalType, LogicalColumn);

/// Columns of several types and very different sizes.
fn columns(stripe: usize) -> Vec<Column> {
    let rows = 2000;
    let numbers = |step: i64| -> Vec<i64> { (0..rows).map(|i| i * step % 1009).collect() };
    let int = LogicalType::Primitive {
        data_type: helium::DataType::I64,
    };
    let mut out = vec![];
    for i in 0..20 {
        let values = LogicalColumn::Primitive(ColumnData::I64(numbers(i + stripe as i64)));
        out.push((format!("int{i}"), int.clone(), values));
    }
    let text = |n: &i64| "x".repeat((n % 50) as usize);
    out.push((
        "text".into(),
        LogicalType::Utf8,
        LogicalColumn::Utf8(numbers(7).iter().map(text).collect()),
    ));
    let present: Vec<bool> = numbers(3).iter().map(|n| n % 3 > 0).collect();
    let values = numbers(3).into_iter().filter(|n| n % 3 > 0).collect();
    out.push((
        "nullable".into(),
        LogicalType::Nullable {
            inner: Box::new(int),
        },
        LogicalColumn::Nullable {
            present,
            value: Box::new(LogicalColumn::Primitive(ColumnData::I64(values))),
        },
    ));
    out
}

fn schema() -> Schema {
    // Without dictionaries, so that the columns fit as they are.
    let columns = columns(0).into_iter().map(|(name, lt, _)| {
        let encodings = helium::schema::encodings::default_encodings(&lt);
        helium::ColumnSpec::new(name, lt, encodings)
    });
    Schema::new(columns.collect())
}

fn writer(threads: usize) -> HeliumWriter<Cursor<Vec<u8>>> {
    let file = Cursor::new(Vec::new());
    HeliumWriter::new(file, schema(), &CoderRegistry::default())
        .unwrap()
        .with_bloom_filters(&["text", "int7"])
        .unwrap()
        .with_threads(threads)
}

fn write_columns(
    writer: &mut HeliumWriter<Cursor<Vec<u8>>>,
    columns: &[(&str, LogicalColumn)],
) -> Result<()> {
    let columns = columns.iter().map(|(name, c)| (*name, || Ok(c.clone())));
    writer.write_columns(columns.collect())
}

#[test]
fn same_file_for_any_number_of_threads() {
    let mut one_by_one = writer(1);
    for stripe in 0..STRIPES {
        for (name, _, column) in columns(stripe) {
            one_by_one.write_column(&name, column).unwrap();
        }
        one_by_one.finish_stripe().unwrap();
    }
    let expected = one_by_one.finish().unwrap().into_inner();

    for threads in [0, 1, 2, 7, 100] {
        let mut writer = writer(threads);
        for stripe in 0..STRIPES {
            let data = columns(stripe);
            let named = data.iter().map(|(n, _, c)| (n.as_str(), c.clone()));
            write_columns(&mut writer, &named.collect::<Vec<_>>()).unwrap();
            writer.finish_stripe().unwrap();
        }
        let bytes = writer.finish().unwrap().into_inner();
        assert!(bytes == expected, "{threads} threads");
    }

    let mut reader = HeliumReader::new(Cursor::new(expected), &CoderRegistry::default()).unwrap();
    for stripe in 0..STRIPES {
        for (name, _, column) in columns(stripe) {
            assert_eq!(reader.read_column_at_stripe(&name, stripe).unwrap(), column);
        }
    }
}

#[test]
fn optimizer_result_does_not_depend_on_threads() {
    let optimize = |threads| {
        let optimizer = Optimizer::new().with_threads(threads);
        optimizer.optimize(columns(0)).unwrap().to_json().unwrap()
    };
    let expected = optimize(1);
    for threads in [0, 3, 100] {
        assert_eq!(optimize(threads), expected);
    }
}

#[test]
fn errors_name_the_column() {
    let ints = |n| LogicalColumn::Primitive(ColumnData::I64(vec![1; n]));
    let text = LogicalColumn::Utf8(vec!["a".into(); 5]);
    for threads in [1, 4] {
        let error = |columns: &[(&str, LogicalColumn)]| {
            write_columns(&mut writer(threads), columns)
                .unwrap_err()
                .to_string()
        };
        let cases = [
            (
                error(&[("int1", ints(5)), ("nope", ints(5))]),
                "nope",
                "not in schema",
            ),
            (
                error(&[("int1", ints(5)), ("int1", ints(5))]),
                "int1",
                "written twice",
            ),
            (
                error(&[("int1", ints(5)), ("int2", ints(6))]),
                "int2",
                "row count",
            ),
            (
                error(&[("int1", ints(5)), ("int2", text.clone())]),
                "int2",
                "",
            ),
        ];
        for (message, column, reason) in cases {
            assert!(
                message.contains(column) && message.contains(reason),
                "{message}"
            );
        }

        // An error while preparing the data.
        let mut writer = writer(threads);
        let failing = |name| (name, || Err(HeliumError::Format("no data".into())));
        let result = writer.write_columns(vec![failing("int1"), failing("int2")]);
        assert!(result.unwrap_err().to_string().contains("no data"));
    }
}
