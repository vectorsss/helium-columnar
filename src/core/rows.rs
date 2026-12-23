//! Rows of several columns that repeat together.
//!
//! [`distinct_rows`] finds and numbers the distinct rows, and [`take_rows`] picks
//! rows by number: the distinct ones to store them, and all of them to read them back.

use std::hash::Hash;

use foldhash::HashMap;

use super::coder::{ColumnData, DataType};
use super::error::{HeliumError, Result};
use super::parallel;
use super::registry::{CoderRegistry, CoderSpec};
use super::schema::{LogicalColumn, LogicalType, build_single_pipeline};

/// A group must save more than this many bytes in a stripe, which is about what its
/// entry in the footer needs.
pub(crate) const GROUP_OVERHEAD: u64 = 64;

/// Whether columns of this type can be in a group: one value per row, or null.
pub(crate) fn can_group(lt: &LogicalType) -> bool {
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
pub(crate) struct DistinctRows {
    /// Where each distinct row is first, in order.
    pub(crate) first: Vec<u32>,
    /// For every row, which of the distinct rows it is.
    pub(crate) ids: Vec<u32>,
}

/// Find the distinct rows of columns whose values [`number_values`] has numbered. All
/// must have the same number of rows.
///
/// `None` if a table of the distinct rows is not worth it: it would have nearly as many
/// rows as the columns do.
pub(crate) fn distinct_rows(numbered: &[&[u32]]) -> Option<DistinctRows> {
    let (first, others) = numbered.split_first()?;
    let rows = u32::try_from(first.len()).ok()?;
    let most = rows - rows / 10;
    let mut ids = first.to_vec();
    let mut distinct = count(&ids);
    for other in others {
        distinct = number_pairs(&mut ids, distinct, other, most)?;
    }
    if distinct >= most {
        return None;
    }
    let mut first = Vec::with_capacity(distinct as usize);
    for (row, &id) in (0..rows).zip(&ids) {
        if id as usize == first.len() {
            first.push(row);
        }
    }
    Some(DistinctRows { first, ids })
}

/// How many numbers there are. They start at 0 and have no gaps.
fn count(numbers: &[u32]) -> u32 {
    numbers.iter().max().map_or(0, |&max| max + 1)
}

/// Replace every number in `a`, which are below `distinct`, by the number of its pair
/// with `b`. Returns how many pairs there are, or `None` if there are `most` or more.
fn number_pairs(a: &mut [u32], distinct: u32, b: &[u32], most: u32) -> Option<u32> {
    // Most numbers in `a` come with only one in `b`, which needs no hashing.
    const NONE: (u32, u32) = (u32::MAX, 0);
    let mut first = vec![NONE; distinct as usize];
    let mut others: HashMap<(u32, u32), u32> = HashMap::default();
    let mut next = 0;
    for (a, &b) in a.iter_mut().zip(b) {
        let known = &mut first[*a as usize];
        let id = if known.0 == b {
            known.1
        } else if *known == NONE {
            *known = (b, next);
            next
        } else {
            *others.entry((*a, b)).or_insert(next)
        };
        if id == next {
            next += 1;
            if next >= most {
                return None;
            }
        }
        *a = id;
    }
    Some(next)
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

/// Number the distinct values of a column in the order in which they appear. Floats are
/// compared by their bits. `None` for columns that [`can_group`] does not allow, and if
/// there are too many rows for the numbers.
pub(crate) fn number_values(column: &LogicalColumn) -> Option<Vec<u32>> {
    use LogicalColumn as LC;
    u32::try_from(column.row_count()).ok()?;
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

/// Encodings to try for the row numbers of a group with `distinct` rows. pcodec is best
/// for long runs, and zstd for patterns such as the same cells in every scan. zstd finds
/// more of them in whole bytes, which are also fast to unpack.
fn group_encodings(distinct: usize) -> [Vec<CoderSpec>; 2] {
    let width = match distinct {
        0..=0x100 => 8,
        0x101..=0x1_0000 => 16,
        0x1_0001..=0x100_0000 => 24,
        _ => 32,
    };
    [
        vec![CoderSpec::new("pcodec")],
        vec![
            CoderSpec::new("bitpack_fixed").with_param("width", width),
            CoderSpec::new("zstd").with_param("level", 6),
        ],
    ]
}

/// Encode the row numbers of a group with the encoding that suits them best.
pub(crate) fn encode_row_numbers(
    rows: &DistinctRows,
    threads: usize,
) -> Result<(Vec<CoderSpec>, Vec<u8>)> {
    let registry = CoderRegistry::default();
    let encode = |coders: Vec<CoderSpec>| {
        let pipeline = build_single_pipeline(DataType::U32, &coders, "<column group>", &registry)?;
        match pipeline.encode(ColumnData::U32(rows.ids.clone()))? {
            ColumnData::Bytes(bytes) => Ok((coders, bytes)),
            _ => Err(HeliumError::Format("row numbers must become bytes".into())),
        }
    };
    parallel::map(group_encodings(rows.first.len()).into(), threads, encode)
        .into_iter()
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .min_by_key(|(_, bytes)| bytes.len())
        .ok_or_else(|| HeliumError::Format("no encoding for row numbers".into()))
}

/// The given rows of `column`, in the given order. A row can be there many times.
///
/// # Errors
///
/// Fails if a row does not exist, or if [`can_group`] does not allow the column.
pub(crate) fn take_rows(column: &LogicalColumn, rows: &[u32]) -> Result<LogicalColumn> {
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
