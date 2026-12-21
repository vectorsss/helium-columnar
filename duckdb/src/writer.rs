//! Writing decoded Helium [`LogicalColumn`]s into DuckDB vectors.
//!
//! DuckDB asks for a chunk of rows at a time. Everything here works on a list of row
//! numbers: `Some(row)` is the row of the Helium column to write next, `None` a null.
//! Each level turns them into the rows of the level below: a nullable column looks up
//! the positions of its present values, a dictionary its entries, and a list its items.
//!
//! The layouts of nested types in DuckDB:
//! - STRUCT: one child vector per field, with the same rows.
//! - LIST: an `(offset, length)` entry per row, and one child vector with the items of
//!   all rows in the chunk.
//! - MAP: a LIST of STRUCT(key, value).

use std::collections::HashMap;
use std::ops::Range;

use duckdb::core::{DataChunkHandle, FlatVector, Inserter, ListVector, StructVector};
use duckdb::ffi::{duckdb_hugeint, duckdb_interval, duckdb_list_entry};

use helium::{ColumnData, LogicalColumn, LogicalType, TimeUnit};

use crate::{BoxErr, VariantName};

/// Write `rows` of `column` into column `index` of the DuckDB output chunk.
pub(crate) fn write_column(
    chunk: &DataChunkHandle,
    index: usize,
    logical_type: &LogicalType,
    column: &LogicalColumn,
    rows: &[Option<usize>],
    counts: &mut PresentCounts,
) -> Result<(), BoxErr> {
    let target = Target::Column { chunk, index };
    write(target, logical_type, column, rows, counts)
}

/// The vector to write to. `duckdb` has no type for a vector of any kind, only ways to
/// get one from its parent.
#[derive(Clone, Copy)]
enum Target<'a> {
    Column {
        chunk: &'a DataChunkHandle,
        index: usize,
    },
    Items {
        list: &'a ListVector<'a>,
        count: usize,
    },
    Field {
        parent: &'a StructVector<'a>,
        index: usize,
        count: usize,
    },
}

impl<'a> Target<'a> {
    /// The values of a scalar column, or the entries of a list. Makes room for all rows.
    fn flat(self) -> FlatVector<'a> {
        match self {
            Target::Column { chunk, index } => chunk.flat_vector(index),
            Target::Items { list, count } => list.child(count),
            Target::Field {
                parent,
                index,
                count,
            } => parent.child(index, count),
        }
    }

    /// Call [`Target::flat`] first, which makes room for the entries.
    fn list(self) -> ListVector<'a> {
        match self {
            Target::Column { chunk, index } => chunk.list_vector(index),
            Target::Items { list, .. } => list.list_child(),
            Target::Field { parent, index, .. } => parent.list_vector_child(index),
        }
    }

    fn structure(self) -> StructVector<'a> {
        match self {
            Target::Column { chunk, index } => chunk.struct_vector(index),
            Target::Items { list, count } => list.struct_child(count),
            Target::Field { parent, index, .. } => parent.struct_vector_child(index),
        }
    }
}

fn write(
    target: Target,
    logical_type: &LogicalType,
    column: &LogicalColumn,
    rows: &[Option<usize>],
    counts: &mut PresentCounts,
) -> Result<(), BoxErr> {
    use LogicalColumn as Column;
    use LogicalType as Type;

    if rows.is_empty() {
        return Ok(());
    }
    match (logical_type, column) {
        (Type::Nullable { inner }, Column::Nullable { present, value }) => {
            let positions = counts.positions(present, rows)?;
            write(target, inner, value, &positions, counts)
        }
        (
            Type::Dictionary { inner },
            Column::Dictionary {
                dictionary,
                indices,
            },
        ) => {
            let entries = rows
                .iter()
                .map(|row| row.map(|r| Ok(*at(indices, r)? as usize)).transpose())
                .collect::<Result<Vec<_>, BoxErr>>()?;
            write(target, inner, dictionary, &entries, counts)
        }
        (Type::Struct { fields: specs }, Column::Struct { fields }) => {
            let mut parent = target.structure();
            for (index, (spec, (_, field))) in specs.iter().zip(fields).enumerate() {
                let field_target = Target::Field {
                    parent: &parent,
                    index,
                    count: rows.len(),
                };
                write(field_target, &spec.logical_type, field, rows, counts)?;
            }
            for row in null_positions(rows) {
                parent.set_null(row);
            }
            Ok(())
        }
        (Type::List { inner }, Column::List { offsets, values }) => {
            write_list(target, offsets, rows, |items, item_rows| {
                write(items, inner, values, item_rows, counts)
            })
        }
        (
            Type::Map { key, value },
            Column::Map {
                offsets,
                keys,
                values,
            },
        ) => write_list(target, offsets, rows, |entries, entry_rows| {
            let parent = &entries.structure();
            let count = entry_rows.len();
            let field = |index| Target::Field {
                parent,
                index,
                count,
            };
            write(field(0), key, keys, entry_rows, counts)?;
            write(field(1), value, values, entry_rows, counts)
        }),

        (Type::Primitive { .. }, Column::Primitive(data)) => {
            write_primitive(target.flat(), data, rows)
        }
        (Type::Utf8, Column::Utf8(strings)) => {
            write_bytes(target.flat(), rows, |r| Ok(at(strings, r)?.as_bytes()))
        }
        (Type::Binary, Column::Binary(blobs)) => {
            write_bytes(target.flat(), rows, |r| Ok(at(blobs, r)?.as_slice()))
        }
        (Type::Bool, Column::Bool(values)) => {
            write_values(target.flat(), rows, |r| at(values, r).copied())
        }
        (Type::Decimal128 { precision, .. }, Column::Decimal128 { values }) => {
            write_decimals(target.flat(), *precision, values, rows)
        }
        (Type::Decimal256 { precision, scale }, Column::Decimal256 { values }) => {
            if *precision > 38 {
                return write_bytes(target.flat(), rows, |r| {
                    Ok(at(values, r)?.to_decimal_string(*scale).into_bytes())
                });
            }
            let values = values
                .iter()
                .map(|v| i128::try_from(*v))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|()| format!("read_he: a decimal has more than {precision} digits"))?;
            write_decimals(target.flat(), *precision, &values, rows)
        }
        (Type::Uuid, Column::Uuid(values)) => write_values(target.flat(), rows, |r| {
            // DuckDB flips the top bit, so that UUIDs sort like signed numbers.
            Ok(hugeint((*at(values, r)? ^ (1 << 127)) as i128))
        }),
        (Type::Time { unit }, Column::Time { values }) => {
            write_values(target.flat(), rows, |r| match unit {
                TimeUnit::Nanos => at(values, r).copied(),
                _ => to_micros(*at(values, r)?, *unit),
            })
        }
        (
            Type::Duration {
                unit: TimeUnit::Nanos,
            },
            Column::Duration { values },
        ) => write_values(target.flat(), rows, |r| at(values, r).copied()),
        (Type::Duration { unit }, Column::Duration { values }) => {
            write_values(target.flat(), rows, |r| {
                Ok(duckdb_interval {
                    months: 0,
                    days: 0,
                    micros: to_micros(*at(values, r)?, *unit)?,
                })
            })
        }
        (Type::Date { .. }, Column::Date32 { values }) => {
            write_values(target.flat(), rows, |r| at(values, r).copied())
        }
        (Type::Date { .. }, Column::Date64 { values }) => {
            write_values(target.flat(), rows, |r| at(values, r).copied())
        }
        (Type::Datetime { unit, timezone }, Column::Datetime { values }) => {
            write_values(target.flat(), rows, |r| {
                let value = *at(values, r)?;
                match timezone {
                    Some(_) => to_micros(value, *unit),
                    None => Ok(value),
                }
            })
        }

        (_, other) => Err(format!(
            "read_he: {} column is not supported or does not match the schema",
            other.variant_name()
        )
        .into()),
    }
}

fn at<T>(values: &[T], row: usize) -> Result<&T, BoxErr> {
    values
        .get(row)
        .ok_or_else(|| format!("read_he: row {row} is outside of its column").into())
}

fn null_positions(rows: &[Option<usize>]) -> impl Iterator<Item = usize> {
    rows.iter()
        .enumerate()
        .filter_map(|(i, row)| row.is_none().then_some(i))
}

/// For each nullable column of a stripe, by the address of its flags: the next row, and
/// how many rows before it are present. Without it, every chunk would count from the
/// start of the stripe. Must not outlive the columns.
#[derive(Default)]
pub(crate) struct PresentCounts(HashMap<usize, (usize, usize)>);

impl PresentCounts {
    /// The position of each row among the present values, which are all that a nullable
    /// column stores.
    fn positions(
        &mut self,
        present: &[bool],
        rows: &[Option<usize>],
    ) -> Result<Vec<Option<usize>>, BoxErr> {
        let count = |rows: Range<usize>| present[rows].iter().filter(|&&p| p).count();
        let counted = self.0.entry(present.as_ptr() as usize).or_default();
        let (mut next, mut before) = *counted;
        let mut positions = rows.to_vec();
        for position in &mut positions {
            let Some(row) = *position else { continue };
            let is_present = *at(present, row)?;
            // Nearly always, `row` is `next`.
            if row > next {
                before += count(next..row);
            } else if row < next {
                before = count(0..row);
            }
            *position = is_present.then_some(before);
            before += usize::from(is_present);
            next = row + 1;
        }
        *counted = (next, before);
        Ok(positions)
    }
}

/// Write the entries of a LIST or MAP, and its items with `write_items`.
fn write_list(
    target: Target,
    offsets: &[u32],
    rows: &[Option<usize>],
    write_items: impl FnOnce(Target, &[Option<usize>]) -> Result<(), BoxErr>,
) -> Result<(), BoxErr> {
    let mut item_rows = Vec::new();
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let items = match *row {
            Some(row) => *at(offsets, row)?..*at(offsets, row + 1)?,
            None => 0..0,
        };
        entries.push(duckdb_list_entry {
            offset: item_rows.len() as u64,
            length: items.len() as u64,
        });
        item_rows.extend(items.map(|item| Some(item as usize)));
    }

    let mut vector = target.flat();
    slots(&mut vector, rows.len())?.copy_from_slice(&entries);
    set_nulls(&mut vector, rows);

    let list = target.list();
    let items = Target::Items {
        list: &list,
        count: item_rows.len(),
    };
    write_items(items, &item_rows)?;
    list.set_len(item_rows.len());
    Ok(())
}

/// The memory for the values of a vector. `T` must be DuckDB's type for them.
fn slots<'a, T>(vector: &'a mut FlatVector, count: usize) -> Result<&'a mut [T], BoxErr> {
    vector
        .as_mut_slice::<T>()
        .get_mut(..count)
        .ok_or_else(|| format!("read_he: DuckDB vector has no room for {count} rows").into())
}

fn set_nulls(vector: &mut FlatVector, rows: &[Option<usize>]) {
    for row in null_positions(rows) {
        vector.set_null(row);
    }
}

fn write_values<T>(
    mut vector: FlatVector,
    rows: &[Option<usize>],
    value: impl Fn(usize) -> Result<T, BoxErr>,
) -> Result<(), BoxErr> {
    for (slot, row) in slots(&mut vector, rows.len())?.iter_mut().zip(rows) {
        if let Some(row) = *row {
            *slot = value(row)?;
        }
    }
    set_nulls(&mut vector, rows);
    Ok(())
}

fn write_bytes<B: AsRef<[u8]>>(
    mut vector: FlatVector,
    rows: &[Option<usize>],
    value: impl Fn(usize) -> Result<B, BoxErr>,
) -> Result<(), BoxErr> {
    for (i, row) in rows.iter().enumerate() {
        if let Some(row) = *row {
            vector.insert(i, value(row)?.as_ref());
        }
    }
    set_nulls(&mut vector, rows);
    Ok(())
}

fn write_primitive(
    vector: FlatVector,
    data: &ColumnData,
    rows: &[Option<usize>],
) -> Result<(), BoxErr> {
    macro_rules! write_as_is {
        ($values:expr) => {
            write_values(vector, rows, |r| at($values, r).copied())
        };
    }
    match data {
        ColumnData::I8(v) => write_as_is!(v),
        ColumnData::I16(v) => write_as_is!(v),
        ColumnData::I32(v) => write_as_is!(v),
        ColumnData::I64(v) => write_as_is!(v),
        ColumnData::U8(v) => write_as_is!(v),
        ColumnData::U16(v) => write_as_is!(v),
        ColumnData::U32(v) => write_as_is!(v),
        ColumnData::U64(v) => write_as_is!(v),
        ColumnData::F16(v) => write_values(vector, rows, |r| Ok(at(v, r)?.to_f32())),
        ColumnData::F32(v) => write_as_is!(v),
        ColumnData::F64(v) => write_as_is!(v),
        ColumnData::Bytes(v) => write_bytes(vector, rows, |r| Ok(std::slice::from_ref(at(v, r)?))),
    }
}

/// DuckDB stores decimals in the smallest integer that has room for their digits.
fn write_decimals(
    vector: FlatVector,
    precision: u8,
    values: &[i128],
    rows: &[Option<usize>],
) -> Result<(), BoxErr> {
    macro_rules! write_as {
        ($integer:ty) => {
            write_values(vector, rows, |r| {
                let value = *at(values, r)?;
                <$integer>::try_from(value).map_err(|_| {
                    format!("read_he: decimal {value} has more than {precision} digits").into()
                })
            })
        };
    }
    match precision {
        0..=4 => write_as!(i16),
        5..=9 => write_as!(i32),
        10..=18 => write_as!(i64),
        _ => write_values(vector, rows, |r| Ok(hugeint(*at(values, r)?))),
    }
}

fn hugeint(value: i128) -> duckdb_hugeint {
    duckdb_hugeint {
        lower: value as u64,
        upper: (value >> 64) as i64,
    }
}

/// DuckDB only has microseconds for times with a time zone, times of day and intervals.
fn to_micros(value: i64, unit: TimeUnit) -> Result<i64, BoxErr> {
    let micros = match unit {
        TimeUnit::Seconds => value.checked_mul(1_000_000),
        TimeUnit::Millis => value.checked_mul(1_000),
        TimeUnit::Micros => Some(value),
        TimeUnit::Nanos => Some(value.div_euclid(1_000)),
    };
    micros
        .ok_or_else(|| format!("read_he: time {value} has too many microseconds for DuckDB").into())
}
