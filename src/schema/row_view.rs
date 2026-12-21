//! Row-indexed access to a [`LogicalColumn`] for the row-oriented exporters.
//!
//! `Nullable` and `Union` store their children compacted: the value of logical
//! row `i` sits at the number of present (or same-variant) rows before `i`.
//! Counting those from the start for every row makes an export quadratic in the
//! row count, so the counts are precomputed here once per block of rows.

use crate::LogicalColumn;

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

/// A [`LogicalColumn`] with precomputed counts for every nested `Nullable` and
/// `Union`.
pub(super) struct RowView<'a> {
    /// The wrapped column.
    pub(super) col: &'a LogicalColumn,
    index: Index<'a>,
    /// Views of the nested columns, in declaration order. `Map` has the keys
    /// first, then the values.
    pub(super) children: Vec<RowView<'a>>,
}

impl<'a> RowView<'a> {
    pub(super) fn new(col: &'a LogicalColumn) -> Self {
        let (index, children) = match col {
            LogicalColumn::Nullable { present, value } => (
                Index::Presence(PresenceIndex::new(present)),
                vec![Self::new(value)],
            ),
            LogicalColumn::Union { tags, variants } => (
                Index::Tags(TagIndex::new(tags, variants.len())),
                variants.iter().map(|(_, c)| Self::new(c)).collect(),
            ),
            LogicalColumn::Struct { fields } => (
                Index::None,
                fields.iter().map(|(_, c)| Self::new(c)).collect(),
            ),
            LogicalColumn::List { values, .. } => (Index::None, vec![Self::new(values)]),
            LogicalColumn::Map { keys, values, .. } => {
                (Index::None, vec![Self::new(keys), Self::new(values)])
            }
            LogicalColumn::Dictionary { dictionary, .. } => {
                (Index::None, vec![Self::new(dictionary)])
            }
            LogicalColumn::Primitive(_)
            | LogicalColumn::Utf8(_)
            | LogicalColumn::Binary(_)
            | LogicalColumn::Bool(_)
            | LogicalColumn::Decimal128 { .. }
            | LogicalColumn::Date32 { .. }
            | LogicalColumn::Date64 { .. }
            | LogicalColumn::Datetime { .. } => (Index::None, Vec::new()),
        };
        Self {
            col,
            index,
            children,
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
