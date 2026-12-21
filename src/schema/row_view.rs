//! Row-indexed access to a [`LogicalColumn`] for the row-oriented exporters.
//!
//! `Nullable` and `Union` store their children compacted: the value of logical
//! row `i` sits at the number of present (or same-variant) rows before `i`.
//! Counting those from the start for every row makes an export quadratic in the
//! row count, so the counts are precomputed here once per block of rows.

use crate::{DateUnit, HeliumError, LogicalColumn, LogicalType, Result};

/// Rows per precomputed count. A lookup scans at most this many flags, and the
/// index costs one `usize` per block (one bit per row on 64-bit targets).
const BLOCK: usize = 64;

/// Rank lookups over a `Nullable` presence bitmap.
pub(super) struct PresenceIndex<'a> {
    present: &'a [bool],
    /// Present rows before each block.
    before: Vec<usize>,
}

impl<'a> PresenceIndex<'a> {
    pub(super) fn new(present: &'a [bool]) -> Self {
        let mut total = 0;
        let before = present
            .chunks(BLOCK)
            .map(|block| {
                let start = total;
                total += block.iter().filter(|&&p| p).count();
                start
            })
            .collect();
        Self { present, before }
    }

    /// Position of `row` in the compacted values, or `None` if the row is null
    /// or out of range.
    pub(super) fn compact(&self, row: usize) -> Option<usize> {
        if !self.present.get(row).copied().unwrap_or(false) {
            return None;
        }
        let block = row / BLOCK;
        let within = self.present[block * BLOCK..row]
            .iter()
            .filter(|&&p| p)
            .count();
        Some(self.before[block] + within)
    }
}

/// Rank lookups over a `Union` tag column.
struct TagIndex<'a> {
    tags: &'a [u8],
    variants: usize,
    /// Rows of each variant before each block, `variants` entries per block.
    before: Vec<usize>,
}

impl<'a> TagIndex<'a> {
    fn new(tags: &'a [u8], variants: usize) -> Self {
        let mut totals = vec![0usize; variants];
        let mut before = Vec::with_capacity(tags.len().div_ceil(BLOCK) * variants);
        for block in tags.chunks(BLOCK) {
            before.extend_from_slice(&totals);
            for &tag in block {
                if let Some(total) = totals.get_mut(tag as usize) {
                    *total += 1;
                }
            }
        }
        Self {
            tags,
            variants,
            before,
        }
    }

    /// Position of `row` within its variant's compacted values, or `None` if
    /// the row is out of range or its tag names no variant.
    fn compact(&self, row: usize) -> Option<usize> {
        let tag = *self.tags.get(row)?;
        if tag as usize >= self.variants {
            return None;
        }
        let block = row / BLOCK;
        let within = self.tags[block * BLOCK..row]
            .iter()
            .filter(|&&t| t == tag)
            .count();
        Some(self.before[block * self.variants + tag as usize] + within)
    }
}

enum Index<'a> {
    /// The children share this column's row numbering, or map rows by offset
    /// or dictionary slot, so no count is needed.
    None,
    Presence(PresenceIndex<'a>),
    Tags(TagIndex<'a>),
}

/// A [`LogicalColumn`] and its type, with precomputed counts for every nested `Nullable` and
/// `Union`.
pub(super) struct RowView<'a> {
    /// The wrapped column.
    pub(super) col: &'a LogicalColumn,
    /// Its type, which has what the values alone do not tell: the unit of a
    /// time and the scale of a decimal.
    pub(super) lt: &'a LogicalType,
    index: Index<'a>,
    /// Views of the nested columns, in declaration order. `Map` has the keys
    /// first, then the values.
    pub(super) children: Vec<RowView<'a>>,
}

impl<'a> RowView<'a> {
    /// Fails if the data of `col` does not have the shape of `lt`.
    pub(super) fn new(col: &'a LogicalColumn, lt: &'a LogicalType) -> Result<Self> {
        let mismatch = || {
            HeliumError::Format(format!(
                "cannot export column: its data does not match type {lt:?}"
            ))
        };
        let (index, children) = match (col, lt) {
            (LogicalColumn::Nullable { present, value }, LogicalType::Nullable { inner }) => (
                Index::Presence(PresenceIndex::new(present)),
                vec![Self::new(value, inner)?],
            ),
            (LogicalColumn::Union { tags, variants }, LogicalType::Union { variants: types })
                if variants.len() == types.len() =>
            {
                (
                    Index::Tags(TagIndex::new(tags, variants.len())),
                    variants
                        .iter()
                        .zip(types)
                        .map(|((_, c), (_, t))| Self::new(c, t))
                        .collect::<Result<_>>()?,
                )
            }
            (LogicalColumn::Struct { fields }, LogicalType::Struct { fields: types })
                if fields.len() == types.len() =>
            {
                (
                    Index::None,
                    fields
                        .iter()
                        .zip(types)
                        .map(|((_, c), t)| Self::new(c, &t.logical_type))
                        .collect::<Result<_>>()?,
                )
            }
            (LogicalColumn::List { values, .. }, LogicalType::List { inner }) => {
                (Index::None, vec![Self::new(values, inner)?])
            }
            (LogicalColumn::Map { keys, values, .. }, LogicalType::Map { key, value }) => (
                Index::None,
                vec![Self::new(keys, key)?, Self::new(values, value)?],
            ),
            (LogicalColumn::Dictionary { dictionary, .. }, LogicalType::Dictionary { inner }) => {
                (Index::None, vec![Self::new(dictionary, inner)?])
            }
            (LogicalColumn::Primitive(_), LogicalType::Primitive { .. })
            | (LogicalColumn::Utf8(_), LogicalType::Utf8)
            | (LogicalColumn::Binary(_), LogicalType::Binary)
            | (LogicalColumn::Bool(_), LogicalType::Bool)
            | (LogicalColumn::Decimal128 { .. }, LogicalType::Decimal128 { .. })
            | (
                LogicalColumn::Date32 { .. },
                LogicalType::Date {
                    unit: DateUnit::Days,
                },
            )
            | (
                LogicalColumn::Date64 { .. },
                LogicalType::Date {
                    unit: DateUnit::Millis,
                },
            )
            | (LogicalColumn::Datetime { .. }, LogicalType::Datetime { .. })
            | (LogicalColumn::Time { .. }, LogicalType::Time { .. })
            | (LogicalColumn::Duration { .. }, LogicalType::Duration { .. })
            | (LogicalColumn::Decimal256 { .. }, LogicalType::Decimal256 { .. })
            | (LogicalColumn::Uuid(_), LogicalType::Uuid) => (Index::None, Vec::new()),
            _ => return Err(mismatch()),
        };
        Ok(Self {
            col,
            lt,
            index,
            children,
        })
    }

    /// The text of a decimal, date, time or UUID, for CSV and JSON; `None` for other
    /// types and rows out of range.
    #[cfg(any(feature = "schema-csv", feature = "schema-json"))]
    pub(super) fn text(&self, row: usize) -> Option<String> {
        use super::text::{format_date32, format_date64, format_datetime, format_time};
        match (self.col, self.lt) {
            (LogicalColumn::Decimal128 { values }, LogicalType::Decimal128 { scale, .. }) => values
                .get(row)
                .map(|&v| crate::I256::from(v).to_decimal_string(*scale)),
            (LogicalColumn::Date32 { values }, _) => values.get(row).map(|&v| format_date32(v)),
            (LogicalColumn::Date64 { values }, _) => values.get(row).map(|&v| format_date64(v)),
            (LogicalColumn::Datetime { values }, LogicalType::Datetime { unit, .. }) => {
                values.get(row).map(|&v| format_datetime(v, *unit))
            }
            (LogicalColumn::Time { values }, LogicalType::Time { unit })
            | (LogicalColumn::Duration { values }, LogicalType::Duration { unit }) => {
                values.get(row).map(|&v| format_time(v, *unit))
            }
            (LogicalColumn::Decimal256 { values }, LogicalType::Decimal256 { scale, .. }) => {
                values.get(row).map(|&v| v.to_decimal_string(*scale))
            }
            (LogicalColumn::Uuid(values), _) => values.get(row).map(|&v| crate::format_uuid(v)),
            _ => None,
        }
    }

    /// Position of `row` in the compacted child that holds its value.
    ///
    /// `None` means a null row for `Nullable`, and an out-of-range row or tag
    /// for `Union`. For every other column the row number is unchanged.
    pub(super) fn compact(&self, row: usize) -> Option<usize> {
        match &self.index {
            Index::None => Some(row),
            Index::Presence(index) => index.compact(row),
            Index::Tags(index) => index.compact(row),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Row counts around the block size, where an off-by-one would show.
    const LENGTHS: [usize; 6] = [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 3 * BLOCK + 7];

    #[test]
    fn presence_matches_counting_from_the_start() {
        for len in LENGTHS {
            let present: Vec<bool> = (0..len).map(|i| i % 3 != 0 && i % 7 != 2).collect();
            let index = PresenceIndex::new(&present);
            for row in 0..len {
                let want = present[row].then(|| present[..row].iter().filter(|&&p| p).count());
                assert_eq!(index.compact(row), want, "len {len} row {row}");
            }
            assert_eq!(index.compact(len), None);
        }
    }

    #[test]
    fn tags_match_counting_from_the_start() {
        for len in LENGTHS {
            // Tag 3 names no variant.
            let tags: Vec<u8> = (0..len).map(|i| (i * i % 11 % 4) as u8).collect();
            let index = TagIndex::new(&tags, 3);
            for row in 0..len {
                let tag = tags[row];
                let want = (tag < 3).then(|| tags[..row].iter().filter(|&&t| t == tag).count());
                assert_eq!(index.compact(row), want, "len {len} row {row}");
            }
            assert_eq!(index.compact(len), None);
        }
    }
}
