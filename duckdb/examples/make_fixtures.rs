//! Generate `.he` test fixtures that the CLI converters cannot easily produce:
//! a `Map`-typed column, a multi-stripe `Nullable` column whose non-null values
//! straddle stripe and chunk boundaries, and a file with nested columns, booleans,
//! decimals and times that is long enough to need several chunks per stripe.
//!
//! Used by `smoke.sh`.
//!
//! Usage: `make_fixtures <map_out.he> <nullable_out.he> <types_out.he>`

use std::fs::File;

use helium::schema::encodings::default_encodings;
use helium::{
    CoderRegistry, ColumnData, ColumnSpec, DataType, FieldSpec, HeliumWriter, I256, LogicalColumn,
    LogicalType, Schema, TimeUnit, f16,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut path = || {
        args.next()
            .ok_or("usage: make_fixtures <map.he> <nullable.he> <types.he>")
    };
    let (map_out, nullable_out, types_out) = (path()?, path()?, path()?);

    write_map_fixture(&map_out)?;
    write_nullable_multistripe_fixture(&nullable_out)?;
    write_types_fixture(&types_out)?;
    Ok(())
}

/// A 4-row file with an `id` column and a `Map<Utf8, I64>` column.
fn write_map_fixture(path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let key_lt = LogicalType::Utf8;
    let value_lt = LogicalType::Primitive {
        data_type: DataType::I64,
    };
    let map_lt = LogicalType::Map {
        key: Box::new(key_lt.clone()),
        value: Box::new(value_lt.clone()),
    };

    let schema = Schema::new(vec![
        ColumnSpec::primitive(
            "id",
            DataType::I64,
            vec![
                helium::CoderSpec::new("leb128"),
                helium::CoderSpec::new("zstd"),
            ],
        ),
        ColumnSpec::map("attrs", key_lt, value_lt, default_encodings(&map_lt)),
    ]);

    let registry = CoderRegistry::default();
    let file = File::create(path)?;
    let mut writer = HeliumWriter::new(file, schema, &registry)?;

    // 4 rows. attrs row i has i entries: {k0: 0, k1: 10, ...}.
    let id = LogicalColumn::Primitive(ColumnData::I64(vec![1, 2, 3, 4]));

    // Build the map: offsets [0,1,3,6,10], keys/values flattened.
    let mut offsets = vec![0u32];
    let mut keys: Vec<String> = Vec::new();
    let mut values: Vec<i64> = Vec::new();
    for row in 0..4 {
        let n = row + 1;
        for j in 0..n {
            keys.push(format!("k{j}"));
            values.push((j as i64) * 10);
        }
        // offsets always non-empty (seeded with 0).
        let last = *offsets.last().unwrap_or(&0);
        offsets.push(last + n as u32);
    }
    let attrs = LogicalColumn::Map {
        offsets,
        keys: Box::new(LogicalColumn::Utf8(keys)),
        values: Box::new(LogicalColumn::Primitive(ColumnData::I64(values))),
    };

    writer.write_column("id", id)?;
    writer.write_column("attrs", attrs)?;
    writer.finish()?;
    Ok(())
}

/// A multi-stripe file with a `Nullable<I64>` column whose nulls fall at
/// stripe and chunk boundaries — exercises absolute-row indexing of the
/// compacted inner values across boundaries.
fn write_nullable_multistripe_fixture(path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let inner = LogicalType::Primitive {
        data_type: DataType::I64,
    };
    let nullable_lt = LogicalType::Nullable {
        inner: Box::new(inner.clone()),
    };

    let schema = Schema::new(vec![
        ColumnSpec::primitive(
            "id",
            DataType::I64,
            vec![
                helium::CoderSpec::new("leb128"),
                helium::CoderSpec::new("zstd"),
            ],
        ),
        ColumnSpec::nullable("v", inner, default_encodings(&nullable_lt)),
    ]);

    let registry = CoderRegistry::default();
    let file = File::create(path)?;
    let mut writer = HeliumWriter::new(file, schema, &registry)?;

    // 3 stripes of 5000 rows each. v is null when (row % 3 == 0), so nulls and
    // non-nulls straddle the 5000-row stripe boundaries and the 2048 chunk size.
    let stripe_rows = 5000usize;
    let mut global_row = 0i64;
    for _stripe in 0..3 {
        let ids: Vec<i64> = (0..stripe_rows as i64).map(|r| global_row + r).collect();
        let mut present = Vec::with_capacity(stripe_rows);
        let mut compact: Vec<i64> = Vec::new();
        for r in 0..stripe_rows {
            let abs = global_row + r as i64;
            if abs % 3 == 0 {
                present.push(false);
            } else {
                present.push(true);
                compact.push(abs * 2);
            }
        }
        writer.write_column("id", LogicalColumn::Primitive(ColumnData::I64(ids)))?;
        writer.write_column(
            "v",
            LogicalColumn::Nullable {
                present,
                value: Box::new(LogicalColumn::Primitive(ColumnData::I64(compact))),
            },
        )?;
        writer.finish_stripe()?;
        global_row += stripe_rows as i64;
    }
    writer.finish()?;
    Ok(())
}

/// 10,000 rows in stripes of 4,500, more than the 2,048 rows of a DuckDB chunk. Every
/// value follows from `id`; `smoke.sh` has the same formulas in SQL.
fn write_types_fixture(path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let ids: Vec<i64> = (0..10_000).collect();
    let registry = CoderRegistry::default();
    let specs = types_columns(&[])
        .into_iter()
        .map(|(name, lt, _)| {
            let encodings = default_encodings(&lt);
            ColumnSpec::new(name, lt, encodings)
        })
        .collect();
    let mut writer = HeliumWriter::new(File::create(path)?, Schema::new(specs), &registry)?;
    for stripe in ids.chunks(4_500) {
        for (name, _, column) in types_columns(stripe) {
            writer.write_column(name, column)?;
        }
        writer.finish_stripe()?;
    }
    writer.finish()?;
    Ok(())
}

fn types_columns(ids: &[i64]) -> Vec<(&'static str, LogicalType, LogicalColumn)> {
    let int = || LogicalType::Primitive {
        data_type: DataType::I64,
    };
    let ints = |v: Vec<i64>| LogicalColumn::Primitive(ColumnData::I64(v));
    let list_type = |inner| LogicalType::List {
        inner: Box::new(inner),
    };
    let nullable_type = |inner| LogicalType::Nullable {
        inner: Box::new(inner),
    };
    let offsets = |lengths: &mut dyn Iterator<Item = i64>| {
        let mut offsets = vec![0u32];
        let mut end = 0;
        for length in lengths {
            end += length as u32;
            offsets.push(end);
        }
        offsets
    };
    // `id % 4` items per row: the pairs (id, position in the list).
    let items: Vec<(i64, i64)> = ids
        .iter()
        .flat_map(|&id| (0..id % 4).map(move |j| (id, j)))
        .collect();
    let item_offsets = offsets(&mut ids.iter().map(|id| id % 4));
    // Null in every fifth row.
    let present: Vec<bool> = ids.iter().map(|id| id % 5 != 0).collect();
    let present_ids: Vec<i64> = ids.iter().copied().filter(|id| id % 5 != 0).collect();
    let nullable = |value| LogicalColumn::Nullable {
        present: present.clone(),
        value: Box::new(value),
    };
    let decimal_type = |precision, scale| LogicalType::Decimal128 { precision, scale };
    let decimals = |ids: &[i64]| LogicalColumn::Decimal128 {
        values: ids.iter().map(|&id| 1_000 - i128::from(id)).collect(),
    };
    let wide_type = |precision, scale| LogicalType::Decimal256 { precision, scale };
    let wide = |factor: i128| LogicalColumn::Decimal256 {
        values: ids
            .iter()
            .map(|&id| I256::from((1_000 - i128::from(id)) * factor))
            .collect(),
    };
    let time_type = |unit, zone: Option<&str>| LogicalType::Datetime {
        unit,
        timezone: zone.map(str::to_owned),
    };
    let times = |values: Vec<i64>| LogicalColumn::Datetime { values };
    let even = |ids: &[i64]| LogicalColumn::Bool(ids.iter().map(|id| id % 2 == 0).collect());

    vec![
        ("id", int(), ints(ids.to_vec())),
        (
            "list",
            list_type(nullable_type(int())),
            LogicalColumn::List {
                offsets: item_offsets.clone(),
                values: Box::new(LogicalColumn::Nullable {
                    present: items.iter().map(|(id, j)| (id + j) % 3 != 0).collect(),
                    value: Box::new(ints(
                        items
                            .iter()
                            .map(|(id, j)| id + j)
                            .filter(|v| v % 3 != 0)
                            .collect(),
                    )),
                }),
            },
        ),
        (
            "lists",
            list_type(list_type(LogicalType::Utf8)),
            LogicalColumn::List {
                offsets: item_offsets.clone(),
                values: Box::new(LogicalColumn::List {
                    offsets: offsets(&mut items.iter().map(|(_, j)| j + 1)),
                    values: Box::new(LogicalColumn::Utf8(
                        items
                            .iter()
                            .flat_map(|(id, j)| {
                                (0..j + 1).map(move |k| format!("row {id}, item {k}"))
                            })
                            .collect(),
                    )),
                }),
            },
        ),
        (
            "map",
            LogicalType::Map {
                key: Box::new(LogicalType::Utf8),
                value: Box::new(decimal_type(5, 2)),
            },
            LogicalColumn::Map {
                offsets: item_offsets,
                keys: Box::new(LogicalColumn::Utf8(
                    items.iter().map(|(_, j)| format!("k{j}")).collect(),
                )),
                values: Box::new(LogicalColumn::Decimal128 {
                    values: items.iter().map(|(id, j)| i128::from(id + j)).collect(),
                }),
            },
        ),
        (
            "struct",
            nullable_type(LogicalType::Struct {
                fields: vec![
                    FieldSpec::new("a", int(), default_encodings(&int())),
                    FieldSpec::new("l", list_type(int()), default_encodings(&list_type(int()))),
                ],
            }),
            nullable(LogicalColumn::Struct {
                fields: vec![
                    ("a".into(), ints(present_ids.clone())),
                    (
                        "l".into(),
                        LogicalColumn::List {
                            offsets: offsets(&mut present_ids.iter().map(|id| id % 3)),
                            values: Box::new(ints(
                                present_ids
                                    .iter()
                                    .flat_map(|&id| (0..id % 3).map(move |_| id))
                                    .collect(),
                            )),
                        },
                    ),
                ],
            }),
        ),
        ("flag", LogicalType::Bool, even(ids)),
        (
            "nflag",
            nullable_type(LogicalType::Bool),
            nullable(even(&present_ids)),
        ),
        ("dec4", decimal_type(4, 0), decimals(ids)),
        ("dec9", decimal_type(9, 2), decimals(ids)),
        (
            "dec18",
            nullable_type(decimal_type(18, 6)),
            nullable(decimals(&present_ids)),
        ),
        ("dec38", decimal_type(38, 10), decimals(ids)),
        (
            "ts_ms",
            nullable_type(time_type(TimeUnit::Millis, None)),
            nullable(times(present_ids.clone())),
        ),
        (
            "tz_s",
            time_type(TimeUnit::Seconds, Some("UTC")),
            times(ids.to_vec()),
        ),
        (
            "tz_ms",
            time_type(TimeUnit::Millis, Some("UTC")),
            times(ids.to_vec()),
        ),
        (
            "tz_ns",
            time_type(TimeUnit::Nanos, Some("UTC")),
            times(ids.iter().map(|id| id * 1_000).collect()),
        ),
        (
            "f16",
            LogicalType::Primitive {
                data_type: DataType::F16,
            },
            LogicalColumn::Primitive(ColumnData::F16(
                ids.iter()
                    .map(|id| f16::from_f64((id % 100) as f64 / 4.0))
                    .collect(),
            )),
        ),
        ("wide38", wide_type(38, 2), wide(1)),
        ("wide76", wide_type(76, 30), wide(10i128.pow(30))),
        (
            "uuid",
            nullable_type(LogicalType::Uuid),
            nullable(LogicalColumn::Uuid(
                // The highest hexadecimal digit differs, which sets and clears the top bit.
                present_ids
                    .iter()
                    .map(|&id| ((id % 16) as u128) << 124 | id as u128)
                    .collect(),
            )),
        ),
        (
            "time_s",
            LogicalType::Time {
                unit: TimeUnit::Seconds,
            },
            LogicalColumn::Time {
                values: ids.to_vec(),
            },
        ),
        (
            "time_ns",
            LogicalType::Time {
                unit: TimeUnit::Nanos,
            },
            LogicalColumn::Time {
                values: ids.to_vec(),
            },
        ),
        (
            "dur_ms",
            LogicalType::Duration {
                unit: TimeUnit::Millis,
            },
            LogicalColumn::Duration {
                values: ids.iter().map(|id| 1_000 - id).collect(),
            },
        ),
        (
            "dur_ns",
            LogicalType::Duration {
                unit: TimeUnit::Nanos,
            },
            LogicalColumn::Duration {
                values: ids.to_vec(),
            },
        ),
    ]
}
