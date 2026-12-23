//! Rows of several columns that repeat together.
//!
//! [`distinct_rows`] finds the distinct rows and numbers them, and [`take_rows`] picks
//! rows by number: the distinct ones to store them, and all of them to read them back.

use std::hash::Hash;

use foldhash::HashMap;

use super::coder::ColumnData;
use super::error::{HeliumError, Result};
use super::parallel;
use super::schema::{LogicalColumn, LogicalType};

/// Whether columns of this type can be in a group: one value per row, or null.
pub(super) fn can_group(lt: &LogicalType) -> bool {
    match lt {
        LogicalType::Nullable { inner } => can_group(inner),
        LogicalType::Struct { .. }
        | LogicalType::List { .. }
        | LogicalType::Map { .. }
        | LogicalType::Union { .. } => false,
        _ => true,
    }
}

/// The distinct rows of some columns.
pub(super) struct DistinctRows {
    /// Where each distinct row is first, in order.
    pub(super) first: Vec<u32>,
    /// For every row, which of the distinct rows it is.
    pub(super) ids: Vec<u32>,
}

/// Find the distinct rows of `columns`, which have the same number of rows. `None` if
/// there are too many rows for the numbers, or a column has values that
/// [`can_group`] does not allow.
///
/// Floats are compared by their bits.
pub(super) fn distinct_rows(columns: &[LogicalColumn], threads: usize) -> Option<DistinctRows> {
    let rows = columns.first()?.row_count();
    u32::try_from(rows).ok()?;
    let numbered = parallel::map(columns.iter().collect(), threads, number_values);
    let mut numbered = numbered
        .into_iter()
        .collect::<Option<Vec<_>>>()?
        .into_iter();
    let mut ids = numbered.next()?;
    for other in numbered {
        ids = number(ids.iter().zip(&other).map(|(&a, &b)| (a, b)));
    }
    let mut first = Vec::new();
    for (row, &id) in (0..).zip(&ids) {
        if id as usize == first.len() {
            first.push(row);
        }
    }
    Some(DistinctRows { first, ids })
}

/// Number the distinct values of `values` in the order in which they appear.
fn number<K: Hash + Eq + Copy>(values: impl ExactSizeIterator<Item = K>) -> Vec<u32> {
    let mut numbers: HashMap<K, u32> = HashMap::default();
    let mut out = Vec::with_capacity(values.len());
    let mut last = None;
    for value in values {
        // Most values are the same as the one before.
        let id = match last {
            Some((previous, id)) if previous == value => id,
            _ => {
                let next = numbers.len() as u32;
                *numbers.entry(value).or_insert(next)
            }
        };
        last = Some((value, id));
        out.push(id);
    }
    out
}

fn number_values(column: &LogicalColumn) -> Option<Vec<u32>> {
    use LogicalColumn as LC;
    Some(match column {
        LC::Nullable { present, value } => {
            let mut values = number_values(value)?.into_iter();
            // Numbers from 1, so that 0 is null.
            let with_nulls: Option<Vec<u32>> = present
                .iter()
                .map(|&p| {
                    if p {
                        values.next().map(|v| v + 1)
                    } else {
                        Some(0)
                    }
                })
                .collect();
            number(with_nulls?.into_iter())
        }
        LC::Primitive(values) => match values {
            ColumnData::I8(v) => number(v.iter()),
            ColumnData::I16(v) => number(v.iter()),
            ColumnData::I32(v) => number(v.iter()),
            ColumnData::I64(v) => number(v.iter()),
            ColumnData::U8(v) => number(v.iter()),
            ColumnData::U16(v) => number(v.iter()),
            ColumnData::U32(v) => number(v.iter()),
            ColumnData::U64(v) => number(v.iter()),
            ColumnData::F16(v) => number(v.iter().map(|x| x.to_bits())),
            ColumnData::F32(v) => number(v.iter().map(|x| x.to_bits())),
            ColumnData::F64(v) => number(v.iter().map(|x| x.to_bits())),
            ColumnData::Bytes(_) => return None,
        },
        LC::Utf8(v) => number(v.iter().map(String::as_str)),
        LC::Binary(v) => number(v.iter().map(Vec::as_slice)),
        LC::Bool(v) => number(v.iter()),
        LC::Decimal128 { values } => number(values.iter()),
        LC::Decimal256 { values } => number(values.iter()),
        LC::Date32 { values } => number(values.iter()),
        LC::Date64 { values }
        | LC::Datetime { values }
        | LC::Time { values }
        | LC::Duration { values } => number(values.iter()),
        LC::Uuid(values) => number(values.iter()),
        LC::Dictionary { indices, .. } => number(indices.iter()),
        LC::Struct { .. } | LC::List { .. } | LC::Map { .. } | LC::Union { .. } => return None,
    })
}

/// The given rows of `column`, in the given order. A row can be there many times.
///
/// # Errors
///
/// Fails if a row does not exist, or if [`can_group`] does not allow the column.
pub(super) fn take_rows(column: &LogicalColumn, rows: &[u32]) -> Result<LogicalColumn> {
    use LogicalColumn as LC;
    // Checked once, because the reads below are the inner loop of the reader.
    let count = column.row_count();
    let last = rows.iter().fold(0, |max, &row| max.max(row));
    if !rows.is_empty() && last as usize >= count {
        return Err(HeliumError::Format(format!(
            "row number out of range: there are {count} distinct rows"
        )));
    }
    fn take<T: Clone>(values: &[T], rows: &[u32]) -> Vec<T> {
        rows.iter()
            .map(|&row| values[row as usize].clone())
            .collect()
    }
    Ok(match column {
        LC::Nullable { present, value } if present.iter().all(|&p| p) => LC::Nullable {
            present: vec![true; rows.len()],
            value: Box::new(take_rows(value, rows)?),
        },
        LC::Nullable { present, value } => {
            let mut positions = Vec::with_capacity(present.len());
            let mut position = 0;
            for &p in present {
                positions.push(position);
                position += u32::from(p);
            }
            let present = take(present, rows);
            let of_values: Vec<u32> = rows
                .iter()
                .zip(&present)
                .filter(|&(_, &p)| p)
                .map(|(&row, _)| positions[row as usize])
                .collect();
            LC::Nullable {
                value: Box::new(take_rows(value, &of_values)?),
                present,
            }
        }
        LC::Primitive(values) => LC::Primitive(match values {
            ColumnData::I8(v) => ColumnData::I8(take(v, rows)),
            ColumnData::I16(v) => ColumnData::I16(take(v, rows)),
            ColumnData::I32(v) => ColumnData::I32(take(v, rows)),
            ColumnData::I64(v) => ColumnData::I64(take(v, rows)),
            ColumnData::U8(v) => ColumnData::U8(take(v, rows)),
            ColumnData::U16(v) => ColumnData::U16(take(v, rows)),
            ColumnData::U32(v) => ColumnData::U32(take(v, rows)),
            ColumnData::U64(v) => ColumnData::U64(take(v, rows)),
            ColumnData::F16(v) => ColumnData::F16(take(v, rows)),
            ColumnData::F32(v) => ColumnData::F32(take(v, rows)),
            ColumnData::F64(v) => ColumnData::F64(take(v, rows)),
            ColumnData::Bytes(v) => ColumnData::Bytes(take(v, rows)),
        }),
        LC::Utf8(v) => LC::Utf8(take(v, rows)),
        LC::Binary(v) => LC::Binary(take(v, rows)),
        LC::Bool(v) => LC::Bool(take(v, rows)),
        LC::Decimal128 { values } => LC::Decimal128 {
            values: take(values, rows),
        },
        LC::Decimal256 { values } => LC::Decimal256 {
            values: take(values, rows),
        },
        LC::Date32 { values } => LC::Date32 {
            values: take(values, rows),
        },
        LC::Date64 { values } => LC::Date64 {
            values: take(values, rows),
        },
        LC::Datetime { values } => LC::Datetime {
            values: take(values, rows),
        },
        LC::Time { values } => LC::Time {
            values: take(values, rows),
        },
        LC::Duration { values } => LC::Duration {
            values: take(values, rows),
        },
        LC::Uuid(v) => LC::Uuid(take(v, rows)),
        LC::Dictionary {
            dictionary,
            indices,
        } => LC::Dictionary {
            dictionary: dictionary.clone(),
            indices: take(indices, rows),
        },
        LC::Struct { .. } | LC::List { .. } | LC::Map { .. } | LC::Union { .. } => {
            return Err(HeliumError::Format(
                "a nested column cannot be in a column group".into(),
            ));
        }
    })
}
