//! Per-stripe column statistics and containment filters stored in the `.he` footer.
//!
//! This module owns three related concerns:
//!
//! 1. **`MinMaxValue`** — a typed tagged-union of the statistical values that
//!    can appear as min or max for a physical column.
//! 2. **`PhysicalColumnStats`** / **`ContainmentFilter`** — the public types
//!    returned by [`crate::HeliumReader`] for predicate pushdown.
//! 3. **Computation helpers** — the private functions called by
//!    [`crate::HeliumWriter`] at write time to build these structures from
//!    [`crate::LogicalColumn`] data before it is encoded.

use foldhash::HashSet;
use serde::{Deserialize, Serialize};

use super::coder::ColumnData;
use super::int256::I256;
use super::schema::{DateUnit, LogicalColumn, LogicalType, TimeUnit};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Maximum byte length for min/max string/binary statistics stored in the
/// footer. Values longer than this are silently truncated.
pub(super) const STATS_TRUNCATE_BYTES: usize = 256;

/// Most distinct values a [`ContainmentFilter::DistinctSet`] holds.
pub(super) const MAX_DISTINCT_SET_SIZE: usize = 256;

/// Most string or binary bytes a [`ContainmentFilter::DistinctSet`] holds. The
/// sets live in the footer, which every reader loads, so long values must not
/// inflate it.
pub(super) const MAX_DISTINCT_SET_BYTES: usize = 8 * 1024;

/// Largest Bloom filter per stripe and physical column. Up to about 875 000
/// distinct values fit at a 1 % false-positive rate; beyond that the rate rises.
pub(super) const MAX_BLOOM_BYTES: usize = 1024 * 1024;

// ---------------------------------------------------------------------------
// MinMaxValue
// ---------------------------------------------------------------------------

/// A typed min or max value stored per physical column in the footer.
///
/// The `kind` tag is stable JSON wire format (frozen once any `.he` file is
/// written); do not rename or repurpose variants. `content` carries the
/// actual value.
///
/// # Wire-format stability
///
/// All existing variant names (`i8`..`binary`) are frozen.  The semantic
/// variants (`bool`, `decimal128`, `date`, `datetime`) are likewise frozen — do not
/// rename them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum MinMaxValue {
    /// Signed 8-bit integer.
    I8(i8),
    /// Signed 16-bit integer.
    I16(i16),
    /// Signed 32-bit integer.
    I32(i32),
    /// Signed 64-bit integer.
    I64(i64),
    /// Unsigned 8-bit integer.
    U8(u8),
    /// Unsigned 16-bit integer.
    U16(u16),
    /// Unsigned 32-bit integer.
    U32(u32),
    /// Unsigned 64-bit integer.
    U64(u64),
    /// Boolean. `false` is less than `true`.
    Bool(bool),
    /// 16-bit float, widened (NaN excluded — if all values were NaN the field is absent).
    F16(f32),
    /// 32-bit float (NaN excluded — if all values were NaN the field is absent).
    F32(f32),
    /// 64-bit float (NaN excluded — if all values were NaN the field is absent).
    F64(f64),
    /// UTF-8 string. Truncated to 256 bytes if longer (respects UTF-8 boundaries).
    Utf8(String),
    /// Binary blob, base64-encoded for JSON safety. Truncated to
    /// 256 bytes **before** encoding if longer.
    Binary(String),
    /// Decimal128 value stored as (high, low) i64 halves with precision/scale
    /// metadata for unambiguous reconstruction.
    ///
    /// The i128 value = `(high as i128) << 64 | (low as u64 as i128)`.
    Decimal128 {
        /// High 64 bits of the i128 value.
        high: i64,
        /// Low 64 bits of the i128 value (interpret as unsigned to reconstruct).
        low: i64,
        /// Decimal precision (number of significant digits).
        precision: u8,
        /// Decimal scale (digits after the decimal point).
        scale: u8,
    },
    /// Calendar date value.
    ///
    /// - `Days` unit: `value` is an `i32` cast to `i64` (days since 1970-01-01).
    /// - `Millis` unit: `value` is an `i64` (milliseconds since 1970-01-01).
    Date {
        /// Encoded date value (unit-dependent).
        value: i64,
        /// Calendar unit — `Days` or `Millis`.
        unit: DateUnit,
    },
    /// Timestamp value.
    ///
    /// `value` is an `i64` whose interpretation depends on `unit`.
    Datetime {
        /// Encoded timestamp value (unit-dependent).
        value: i64,
        /// Time unit — `Seconds`, `Millis`, `Micros`, or `Nanos`.
        unit: TimeUnit,
        /// Optional IANA time-zone identifier (e.g. `"UTC"`, `"America/New_York"`).
        timezone: Option<String>,
    },
    /// Time of day.
    Time {
        /// Units since midnight.
        value: i64,
        /// Time unit.
        unit: TimeUnit,
    },
    /// Length of time.
    Duration {
        /// Number of units.
        value: i64,
        /// Time unit.
        unit: TimeUnit,
    },
    /// Decimal with more digits than `Decimal128`.
    Decimal256 {
        /// The unscaled value.
        value: I256,
        /// Decimal precision (number of significant digits).
        precision: u8,
        /// Decimal scale (digits after the decimal point).
        scale: u8,
    },
    /// UUID; see [`LogicalColumn::Uuid`].
    Uuid(#[serde(with = "uuid_text")] u128),
}

/// JSON numbers have no 128 bits, so UUIDs are written as text.
mod uuid_text {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    use crate::core::{format_uuid, parse_uuid};

    pub(super) fn serialize<S: Serializer>(value: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format_uuid(*value))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        let text = String::deserialize(d)?;
        parse_uuid(&text).ok_or_else(|| D::Error::custom("not a UUID"))
    }
}

impl MinMaxValue {
    /// Whether this may be a shortened prefix of the original value.
    ///
    /// Truncation backs up to a UTF-8 boundary, so a cut string is at most
    /// three bytes shorter than the limit.
    fn may_be_truncated(&self) -> bool {
        match self {
            Self::Utf8(s) => s.len() + 3 >= STATS_TRUNCATE_BYTES,
            Self::Binary(b64) => b64.len() >= STATS_TRUNCATE_BYTES.div_ceil(3) * 4,
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// PhysicalColumnStats
// ---------------------------------------------------------------------------

/// Per-physical-column statistics returned by [`crate::HeliumReader::stripe_column_stats`].
///
/// These are read directly from the footer metadata — no column data I/O is
/// performed. All fields are `None` for files written before stats were added,
/// or for columns where stats were disabled at write time.
///
/// `min` and `max` describe the data for display. They are not always bounds:
/// NaN and infinities are left out of them, and long strings are truncated. Use
/// [`lower_bound`](Self::lower_bound) and [`upper_bound`](Self::upper_bound) to
/// decide whether a stripe can be skipped.
#[derive(Debug, Clone)]
pub struct PhysicalColumnStats {
    /// Minimum finite value across non-null rows. `None` if there is none.
    pub min: Option<MinMaxValue>,
    /// Maximum finite value across non-null rows. `None` if there is none.
    pub max: Option<MinMaxValue>,
    /// Number of null rows for this physical column. For non-nullable types
    /// this is always `Some(0)`. `None` if stats were not computed.
    pub null_count: Option<u64>,
    /// For float columns, whether any row is NaN or infinite. `None` for other
    /// types, and for files written before this was recorded.
    pub has_non_finite: Option<bool>,
}

impl PhysicalColumnStats {
    /// A value no non-null row sorts before, or `None` if none is known.
    pub fn lower_bound(&self) -> Option<&MinMaxValue> {
        self.min.as_ref().filter(|v| self.covers_all_rows(v))
    }

    /// A value no non-null row sorts after, or `None` if none is known.
    pub fn upper_bound(&self) -> Option<&MinMaxValue> {
        // A truncated string is a prefix, so it sorts before the original.
        self.max
            .as_ref()
            .filter(|v| self.covers_all_rows(v) && !v.may_be_truncated())
    }

    /// The smallest value present, or `None` if it is not known exactly.
    pub fn exact_min(&self) -> Option<&MinMaxValue> {
        self.lower_bound().filter(|v| !v.may_be_truncated())
    }

    /// The largest value present, or `None` if it is not known exactly.
    pub fn exact_max(&self) -> Option<&MinMaxValue> {
        self.upper_bound()
    }

    fn covers_all_rows(&self, v: &MinMaxValue) -> bool {
        match v {
            MinMaxValue::F16(_) | MinMaxValue::F32(_) | MinMaxValue::F64(_) => {
                self.has_non_finite == Some(false)
            }
            _ => true,
        }
    }
}

/// Whether a physical leaf holds NaN or infinities, which min/max leave out.
/// `None` for leaves that are not floats.
pub(super) fn leaf_has_non_finite(part: &ColumnData) -> Option<bool> {
    match part {
        ColumnData::F16(v) => Some(v.iter().any(|x| !x.is_finite())),
        ColumnData::F32(v) => Some(v.iter().any(|x| !x.is_finite())),
        ColumnData::F64(v) => Some(v.iter().any(|x| !x.is_finite())),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// ContainmentFilter
// ---------------------------------------------------------------------------

/// Per-physical-column containment filter for equality pushdown.
///
/// Answers "might this stripe contain value x", so `WHERE col = x` and
/// `WHERE col IN (...)` can skip stripes.
///
/// The writer records a `DistinctSet` for every column that has few distinct
/// values in a stripe, and stores it in the footer. A `Bloom` filter for columns
/// with more values is written only on request
/// ([`crate::HeliumWriter::with_bloom_filters`]) and is stored outside the footer,
/// so readers that do not use it do not load it.
///
/// # Wire format
///
/// The `kind` tag is **frozen** once any `.he` file is written with this
/// filter — do not rename or repurpose variants without a file-format version
/// bump.  The `content` field carries the variant payload. Files written before
/// Bloom filters moved out of the footer carry them inline in this form.
///
/// # False negatives
///
/// `DistinctSet` is exact.  `Bloom` may have false positives (about 1 % unless
/// the stripe exceeds the size limit) but **never** false negatives — if a value
/// is present it will always be reported as `might_contain = true`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ContainmentFilter {
    /// Exact set of distinct values.  Used when cardinality ≤ 256.
    /// Lookup is `O(N)` where N ≤ 256.  Zero false positives or false negatives.
    DistinctSet(Vec<MinMaxValue>),
    /// Probabilistic membership filter.
    ///
    /// Uses two independent 64-bit hashes (Murmur2/64-style) derived with the
    /// `(h1 + i * h2)` trick to generate `k` bit positions.  Achieves ≈1 %
    /// FPP for the default sizing (`k ≈ 7`, `m ≈ 9.585 × n` bits).
    Bloom {
        /// Raw bit array — `bits.len() == m / 8`.
        bits: Vec<u8>,
        /// Number of bits in the filter (always a multiple of 64).
        m: u32,
        /// Number of hash functions (typically 7 for 1 % FPP).
        k: u8,
    },
}

// ---------------------------------------------------------------------------
// Bloom filter helpers
// ---------------------------------------------------------------------------

/// Murmur-inspired 64-bit finaliser (MurmurHash2_64 body).
///
/// Produces a stable, high-quality 64-bit hash from a byte slice.  Not
/// cryptographic; only used for Bloom filter bit-position derivation.
fn murmur64(data: &[u8]) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    let mut h: u64 = 0xe17a_1465u64 ^ (data.len() as u64).wrapping_mul(M);
    let (chunks, rem) = data.as_chunks::<8>();
    for &chunk in chunks {
        let mut k = u64::from_le_bytes(chunk);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            tail |= (b as u64) << (i * 8);
        }
        h ^= tail;
        h = h.wrapping_mul(M);
    }
    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// The bit positions of a key in a Bloom filter of `m` bits with `k` hash
/// functions, given the key's hash.
///
/// The second hash is derived from the first, and the two are combined as
/// `h1 + i * h2`, so a key is hashed once and only its 64-bit hash is needed to
/// insert it.
fn bloom_positions(h1: u64, m: u32, k: u8) -> impl Iterator<Item = usize> {
    let h2 = murmur64(&h1.to_le_bytes());
    (0..k as u64).map(move |i| (h1.wrapping_add(i.wrapping_mul(h2)) % m as u64) as usize)
}

/// Build a Bloom filter over the hashes of the distinct keys.
///
/// Sizing: `m = ceil(9.585 * n)` bits rounded to the next multiple of 64,
/// then capped at `MAX_BLOOM_BYTES * 8` bits.
/// `k = max(1, round((m / n) * ln(2)))`.
fn build_bloom(hashes: &HashSet<u64>) -> ContainmentFilter {
    let n = hashes.len().max(1);
    // m = ceil(-n * ln(0.01) / ln(2)^2) ≈ 9.585 * n bits
    let m_raw = (9.585_f64 * n as f64).ceil() as usize;
    let m_bits = (m_raw.div_ceil(64) * 64).min(MAX_BLOOM_BYTES * 8);
    let m = m_bits as u32;
    let k = ((m as f64 / n as f64) * std::f64::consts::LN_2)
        .round()
        .clamp(1.0, 30.0) as u8;

    let mut bits = vec![0u8; m_bits / 8];
    for &hash in hashes {
        for pos in bloom_positions(hash, m, k) {
            bits[pos / 8] |= 1 << (pos % 8);
        }
    }
    ContainmentFilter::Bloom { bits, m, k }
}

/// Query whether `key` bytes might be present in a Bloom filter.
///
/// Returns `true` if all k bits are set (might be present, with FPP ≈1 %).
/// Returns `false` only if at least one bit is unset (definitely not present).
pub fn bloom_might_contain(bits: &[u8], m: u32, k: u8, key: &[u8]) -> bool {
    bloom_positions(murmur64(key), m, k).all(|pos| bits[pos / 8] & (1 << (pos % 8)) != 0)
}

/// Encode a `MinMaxValue` as the canonical byte sequence used for Bloom
/// filter hashing.
///
/// For numeric types: little-endian binary encoding.
/// For strings: UTF-8 bytes.
/// For binary: raw bytes.
/// For semantic types: a type-prefixed little-endian encoding.
pub fn min_max_value_to_hash_bytes(v: &MinMaxValue) -> Vec<u8> {
    match v {
        MinMaxValue::I8(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::I16(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::I32(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::I64(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::U8(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::U16(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::U32(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::U64(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::Bool(x) => vec![u8::from(*x)],
        MinMaxValue::F16(x) | MinMaxValue::F32(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::F64(x) => x.to_le_bytes().to_vec(),
        MinMaxValue::Utf8(s) => s.as_bytes().to_vec(),
        MinMaxValue::Binary(b64) => b64.as_bytes().to_vec(),
        MinMaxValue::Decimal128 {
            high,
            low,
            precision,
            scale,
        } => {
            // Encode as: high(8) + low(8) + precision(1) + scale(1) = 18 bytes.
            let mut out = Vec::with_capacity(18);
            out.extend_from_slice(&high.to_le_bytes());
            out.extend_from_slice(&low.to_le_bytes());
            out.push(*precision);
            out.push(*scale);
            out
        }
        MinMaxValue::Date { value, unit } => {
            let unit_byte: u8 = match unit {
                DateUnit::Days => 0,
                DateUnit::Millis => 1,
            };
            let mut out = Vec::with_capacity(9);
            out.push(unit_byte);
            out.extend_from_slice(&value.to_le_bytes());
            out
        }
        MinMaxValue::Datetime {
            value,
            unit,
            timezone,
        } => {
            let unit_byte: u8 = match unit {
                TimeUnit::Seconds => 0,
                TimeUnit::Millis => 1,
                TimeUnit::Micros => 2,
                TimeUnit::Nanos => 3,
            };
            let mut out = Vec::with_capacity(9 + timezone.as_deref().map_or(0, |tz| tz.len()));
            out.push(unit_byte);
            out.extend_from_slice(&value.to_le_bytes());
            if let Some(tz) = timezone {
                out.extend_from_slice(tz.as_bytes());
            }
            out
        }
        // Filters hold the raw integers of these.
        MinMaxValue::Time { value, .. } | MinMaxValue::Duration { value, .. } => {
            value.to_le_bytes().to_vec()
        }
        MinMaxValue::Decimal256 { value, .. } => value.to_be_bytes().to_vec(),
        MinMaxValue::Uuid(x) => x.to_be_bytes().to_vec(),
    }
}

/// Query a `ContainmentFilter` for a `MinMaxValue` key.
///
/// Returns `true` if the value **might** be in the filter (conservative),
/// `false` only if it is definitely absent.
pub fn filter_might_contain_mmv(filter: &ContainmentFilter, value: &MinMaxValue) -> bool {
    match filter {
        ContainmentFilter::DistinctSet(set) => set.iter().any(|v| v == value),
        ContainmentFilter::Bloom { bits, m, k } => {
            bloom_might_contain(bits, *m, *k, &min_max_value_to_hash_bytes(value))
        }
    }
}

// ---------------------------------------------------------------------------
// Per-column filter computation
// ---------------------------------------------------------------------------

/// Build the filter for one physical column of one stripe.
///
/// Few distinct values give an exact set. More give a Bloom filter if `bloom` is
/// set, and otherwise nothing, in which case the rest of `values` is not read.
fn build_filter(
    mut values: impl Iterator<Item = MinMaxValue>,
    bloom: bool,
) -> Option<ContainmentFilter> {
    let mut set: HashSet<MinMaxValue> = HashSet::default();
    let mut text_bytes = 0;
    while let Some(v) = values.next() {
        let len = match &v {
            MinMaxValue::Utf8(s) | MinMaxValue::Binary(s) => s.len(),
            _ => 0,
        };
        if set.insert(v) {
            text_bytes += len;
        }
        if set.len() > MAX_DISTINCT_SET_SIZE || text_bytes > MAX_DISTINCT_SET_BYTES {
            if !bloom {
                return None;
            }
            let hash = |v: &MinMaxValue| murmur64(&min_max_value_to_hash_bytes(v));
            let mut hashes: HashSet<u64> = set.iter().map(hash).collect();
            hashes.extend(values.map(|v| hash(&v)));
            return Some(build_bloom(&hashes));
        }
    }
    if set.is_empty() {
        return None;
    }
    let mut sorted: Vec<MinMaxValue> = set.into_iter().collect();
    // Sort for deterministic serialisation (easier to compare in tests).
    sorted.sort_by(mmv_cmp);
    Some(ContainmentFilter::DistinctSet(sorted))
}

/// The physical leaf that holds a column's values, for types with at most one
/// value per row that filters can track.
///
/// `None` for nested types, for decimals, whose values are split in several leaves,
/// and for `Bool`, whose min/max already say which values occur.
pub(crate) fn equality_leaf(lt: &LogicalType) -> Option<usize> {
    match lt {
        LogicalType::Primitive { .. }
        | LogicalType::Date { .. }
        | LogicalType::Datetime { .. }
        | LogicalType::Time { .. }
        | LogicalType::Duration { .. }
        | LogicalType::Uuid => Some(0),
        // Offsets come first.
        LogicalType::Utf8 | LogicalType::Binary => Some(1),
        // The present bitmap comes first.
        LogicalType::Nullable { inner } => equality_leaf(inner).map(|leaf| leaf + 1),
        // The dictionary comes first; its entries are the column's values.
        LogicalType::Dictionary { inner } => equality_leaf(inner),
        _ => None,
    }
}

/// Map a `MinMaxValue` variant to a stable integer discriminant for ordering.
fn mmv_discriminant(v: &MinMaxValue) -> u8 {
    match v {
        MinMaxValue::I8(_) => 0,
        MinMaxValue::I16(_) => 1,
        MinMaxValue::I32(_) => 2,
        MinMaxValue::I64(_) => 3,
        MinMaxValue::U8(_) => 4,
        MinMaxValue::U16(_) => 5,
        MinMaxValue::U32(_) => 6,
        MinMaxValue::U64(_) => 7,
        MinMaxValue::F32(_) => 8,
        MinMaxValue::F64(_) => 9,
        MinMaxValue::Utf8(_) => 10,
        MinMaxValue::Binary(_) => 11,
        MinMaxValue::Decimal128 { .. } => 12,
        MinMaxValue::Date { .. } => 13,
        MinMaxValue::Datetime { .. } => 14,
        MinMaxValue::Bool(_) => 15,
        MinMaxValue::F16(_) => 16,
        MinMaxValue::Time { .. } => 17,
        MinMaxValue::Duration { .. } => 18,
        MinMaxValue::Decimal256 { .. } => 19,
        MinMaxValue::Uuid(_) => 20,
    }
}

/// Total ordering for `MinMaxValue` used to produce a canonical sort order
/// within a `DistinctSet`.  Same-variant values are compared by value;
/// cross-variant ordering falls back to discriminant comparison.
///
/// # Semantic variant handling
///
/// - `Decimal128`: reconstructs the i128 and compares.  Requires same
///   `(precision, scale)` — if they differ the writer invariant is violated;
///   falls back to discriminant ordering.
/// - `Date`: requires same `unit`; compares `value` directly (both represent
///   the same epoch scale).  Unit mismatch → discriminant fallback.
/// - `Datetime`: requires same `unit` and `timezone`; compares `value`.
///   Unit or timezone mismatch → discriminant fallback.
pub(super) fn mmv_cmp(a: &MinMaxValue, b: &MinMaxValue) -> std::cmp::Ordering {
    use MinMaxValue::*;
    match (a, b) {
        (I8(x), I8(y)) => x.cmp(y),
        (I16(x), I16(y)) => x.cmp(y),
        (I32(x), I32(y)) => x.cmp(y),
        (I64(x), I64(y)) => x.cmp(y),
        (U8(x), U8(y)) => x.cmp(y),
        (U16(x), U16(y)) => x.cmp(y),
        (U32(x), U32(y)) => x.cmp(y),
        (U64(x), U64(y)) => x.cmp(y),
        (Bool(x), Bool(y)) => x.cmp(y),
        (F16(x), F16(y)) | (F32(x), F32(y)) => {
            x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal)
        }
        (F64(x), F64(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Utf8(x), Utf8(y)) => x.cmp(y),
        (Binary(x), Binary(y)) => x.cmp(y),
        // Decimal128: same precision/scale → compare reconstructed i128.
        (
            Decimal128 {
                high: ah,
                low: al,
                precision: ap,
                scale: as_,
            },
            Decimal128 {
                high: bh,
                low: bl,
                precision: bp,
                scale: bs,
            },
        ) if ap == bp && as_ == bs => {
            let av: i128 = ((*ah as i128) << 64) | (*al as u64 as i128);
            let bv: i128 = ((*bh as i128) << 64) | (*bl as u64 as i128);
            av.cmp(&bv)
        }
        // Date: same unit → compare values directly (same epoch + same scale).
        (
            Date {
                value: av,
                unit: au,
            },
            Date {
                value: bv,
                unit: bu,
            },
        ) if au == bu => av.cmp(bv),
        // Datetime: same unit AND timezone → compare values.
        (
            Datetime {
                value: av,
                unit: au,
                timezone: atz,
            },
            Datetime {
                value: bv,
                unit: bu,
                timezone: btz,
            },
        ) if au == bu && atz == btz => av.cmp(bv),
        (Time { value: x, unit: ux }, Time { value: y, unit: uy })
        | (Duration { value: x, unit: ux }, Duration { value: y, unit: uy })
            if ux == uy =>
        {
            x.cmp(y)
        }
        (
            Decimal256 {
                value: x,
                precision: px,
                scale: sx,
            },
            Decimal256 {
                value: y,
                precision: py,
                scale: sy,
            },
        ) if (px, sx) == (py, sy) => x.cmp(y),
        (Uuid(x), Uuid(y)) => x.cmp(y),
        // Mixed variants or mismatched semantic metadata: stable ordering by discriminant.
        _ => mmv_discriminant(a).cmp(&mmv_discriminant(b)),
    }
}

// `MinMaxValue` needs to implement `Eq` and `Hash` for use in a `HashSet`.
impl Eq for MinMaxValue {}

impl std::hash::Hash for MinMaxValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            MinMaxValue::I8(v) => v.hash(state),
            MinMaxValue::I16(v) => v.hash(state),
            MinMaxValue::I32(v) => v.hash(state),
            MinMaxValue::I64(v) => v.hash(state),
            MinMaxValue::U8(v) => v.hash(state),
            MinMaxValue::U16(v) => v.hash(state),
            MinMaxValue::U32(v) => v.hash(state),
            MinMaxValue::U64(v) => v.hash(state),
            MinMaxValue::Bool(v) => v.hash(state),
            // For floats: use bit representation so NaN==NaN and -0==+0 are distinct.
            MinMaxValue::F16(v) | MinMaxValue::F32(v) => v.to_bits().hash(state),
            MinMaxValue::F64(v) => v.to_bits().hash(state),
            MinMaxValue::Utf8(s) => s.hash(state),
            MinMaxValue::Binary(s) => s.hash(state),
            MinMaxValue::Decimal128 {
                high,
                low,
                precision,
                scale,
            } => {
                high.hash(state);
                low.hash(state);
                precision.hash(state);
                scale.hash(state);
            }
            MinMaxValue::Date { value, unit } => {
                value.hash(state);
                unit.hash(state);
            }
            MinMaxValue::Datetime {
                value,
                unit,
                timezone,
            } => {
                value.hash(state);
                unit.hash(state);
                timezone.hash(state);
            }
            MinMaxValue::Time { value, unit } | MinMaxValue::Duration { value, unit } => {
                value.hash(state);
                unit.hash(state);
            }
            MinMaxValue::Decimal256 {
                value,
                precision,
                scale,
            } => {
                value.hash(state);
                precision.hash(state);
                scale.hash(state);
            }
            MinMaxValue::Uuid(v) => v.hash(state),
        }
    }
}

// ---------------------------------------------------------------------------
// Filter computation
// ---------------------------------------------------------------------------

/// Compute a `ContainmentFilter` from a `ColumnData` leaf.
///
/// Returns `None` for `Bytes` leaves (no typed values to hash) or empty slices.
/// NaN and infinities are left out: JSON cannot represent them, and readers do
/// not ask filters about them.
fn compute_filter_for_column_data(data: &ColumnData, bloom: bool) -> Option<ContainmentFilter> {
    match data {
        ColumnData::I8(v) => build_filter(v.iter().map(|&x| MinMaxValue::I8(x)), bloom),
        ColumnData::I16(v) => build_filter(v.iter().map(|&x| MinMaxValue::I16(x)), bloom),
        ColumnData::I32(v) => build_filter(v.iter().map(|&x| MinMaxValue::I32(x)), bloom),
        ColumnData::I64(v) => build_filter(v.iter().map(|&x| MinMaxValue::I64(x)), bloom),
        ColumnData::U8(v) => build_filter(v.iter().map(|&x| MinMaxValue::U8(x)), bloom),
        ColumnData::U16(v) => build_filter(v.iter().map(|&x| MinMaxValue::U16(x)), bloom),
        ColumnData::U32(v) => build_filter(v.iter().map(|&x| MinMaxValue::U32(x)), bloom),
        ColumnData::U64(v) => build_filter(v.iter().map(|&x| MinMaxValue::U64(x)), bloom),
        ColumnData::F16(v) => build_filter(
            v.iter()
                .filter(|x| x.is_finite())
                .map(|x| MinMaxValue::F16(x.to_f32())),
            bloom,
        ),
        ColumnData::F32(v) => build_filter(
            v.iter()
                .filter(|x| x.is_finite())
                .map(|&x| MinMaxValue::F32(x)),
            bloom,
        ),
        ColumnData::F64(v) => build_filter(
            v.iter()
                .filter(|x| x.is_finite())
                .map(|&x| MinMaxValue::F64(x)),
            bloom,
        ),
        ColumnData::Bytes(_) => None,
    }
}

/// Compute containment filters for a `LogicalColumn`.
///
/// `bloom` allows a Bloom filter where there are too many values for an exact set.
/// Returns one `Option<ContainmentFilter>` per physical leaf in the same order
/// as `LogicalType::physical_fields()`.  Returns `None` for offset/bitmap leaves
/// and nested types (same policy as min/max stats).
pub(super) fn compute_filters_for_logical_column(
    data: &LogicalColumn,
    lt: &LogicalType,
    bloom: bool,
) -> Vec<Option<ContainmentFilter>> {
    match (data, lt) {
        // --- Primitive leaf ---
        (LogicalColumn::Primitive(d), _) => {
            vec![compute_filter_for_column_data(d, bloom)]
        }
        // --- Utf8 ---
        (LogicalColumn::Utf8(strings), LogicalType::Utf8) => {
            // offsets leaf: no filter
            let values = strings.iter().map(|s| MinMaxValue::Utf8(s.clone()));
            vec![None, build_filter(values, bloom)]
        }
        // --- Binary ---
        (LogicalColumn::Binary(blobs), LogicalType::Binary) => {
            // offsets leaf: no filter; data leaf: Binary
            let values = blobs
                .iter()
                .map(|b| MinMaxValue::Binary(encode_binary_stat(b)));
            vec![None, build_filter(values, bloom)]
        }
        // --- Dictionary{inner} ---
        (LogicalColumn::Dictionary { dictionary, .. }, LogicalType::Dictionary { inner }) => {
            // Delegate to the inner column's filter computation, then append
            // None for the trailing indices leaf.
            let mut result = compute_filters_for_logical_column(dictionary, inner, bloom);
            result.push(None); // indices leaf: no filter
            result
        }
        // --- Struct: recurse ---
        (
            LogicalColumn::Struct { fields: col_fields },
            LogicalType::Struct {
                fields: spec_fields,
            },
        ) => {
            let mut result = Vec::new();
            for ((_, col), spec) in col_fields.iter().zip(spec_fields.iter()) {
                result.extend(compute_filters_for_logical_column(
                    col,
                    &spec.logical_type,
                    bloom,
                ));
            }
            result
        }
        // --- List: offsets + inner ---
        (LogicalColumn::List { values, .. }, LogicalType::List { inner }) => {
            let mut result = vec![None]; // offsets
            result.extend(compute_filters_for_logical_column(values, inner, bloom));
            result
        }
        // --- Map: offsets + keys + values ---
        (LogicalColumn::Map { keys, values, .. }, LogicalType::Map { key, value }) => {
            let mut result = vec![None]; // offsets
            result.extend(compute_filters_for_logical_column(keys, key, bloom));
            result.extend(compute_filters_for_logical_column(values, value, bloom));
            result
        }
        // --- Nullable (recursive): present + inner ---
        (LogicalColumn::Nullable { value, .. }, LogicalType::Nullable { inner }) => {
            let mut result = vec![None]; // present bitmap
            result.extend(compute_filters_for_logical_column(value, inner, bloom));
            result
        }
        // --- Union: tag + per-variant ---
        (
            LogicalColumn::Union {
                variants: col_variants,
                ..
            },
            LogicalType::Union {
                variants: spec_variants,
            },
        ) => {
            let mut result = vec![None]; // tag
            for ((_, col), (_, spec_lt)) in col_variants.iter().zip(spec_variants.iter()) {
                result.extend(compute_filters_for_logical_column(col, spec_lt, bloom));
            }
            result
        }
        // --- Decimal128: two I64 leaves ---
        (LogicalColumn::Decimal128 { .. }, LogicalType::Decimal128 { .. }) => {
            // Decimal128 splits into two i64 halves — equality on split representation
            // is not meaningful, so skip filters for this type.
            vec![None, None]
        }
        // --- Date32 ---
        (LogicalColumn::Date32 { values }, _) => {
            vec![compute_filter_for_column_data(
                &ColumnData::I32(values.clone()),
                bloom,
            )]
        }
        // --- Date64 ---
        (LogicalColumn::Date64 { values }, _) => {
            vec![compute_filter_for_column_data(
                &ColumnData::I64(values.clone()),
                bloom,
            )]
        }
        // --- Datetime ---
        (
            LogicalColumn::Datetime { values }
            | LogicalColumn::Time { values }
            | LogicalColumn::Duration { values },
            _,
        ) => {
            vec![compute_filter_for_column_data(
                &ColumnData::I64(values.clone()),
                bloom,
            )]
        }
        (LogicalColumn::Uuid(values), _) => {
            let values = values.iter().map(|&v| MinMaxValue::Uuid(v));
            vec![build_filter(values, bloom)]
        }
        // Fallback: no filters.
        _ => lt.physical_fields().iter().map(|_| None).collect(),
    }
}

// ---------------------------------------------------------------------------
// Min/max computation
// ---------------------------------------------------------------------------

/// Compute (min, max) from a [`ColumnData`].
///
/// For float types, NaN and infinities are excluded. Returns `(None, None)` if
/// no value remains.
fn compute_min_max(part: &ColumnData) -> (Option<MinMaxValue>, Option<MinMaxValue>) {
    // Integer variants are all `min()`/`max()` over `Ord`, re-wrapped in the
    // matching `MinMaxValue` variant. `$variant` names both the `ColumnData`
    // and `MinMaxValue` arm (they share spelling for every integer width).
    macro_rules! int_min_max {
        ($($variant:ident),* $(,)?) => {
            match part {
                $(ColumnData::$variant(v) => {
                    if v.is_empty() { return (None, None); }
                    // SAFETY: v is non-empty as checked above.
                    let min = *v.iter().min().unwrap();
                    let max = *v.iter().max().unwrap();
                    return (Some(MinMaxValue::$variant(min)), Some(MinMaxValue::$variant(max)));
                })*
                _ => {}
            }
        };
    }
    int_min_max!(I8, I16, I32, I64, U8, U16, U32, U64);
    match part {
        ColumnData::F16(v) => {
            let finite = || v.iter().filter(|x| x.is_finite()).map(|x| x.to_f32());
            (
                finite().min_by(f32::total_cmp).map(MinMaxValue::F16),
                finite().max_by(f32::total_cmp).map(MinMaxValue::F16),
            )
        }
        ColumnData::F32(v) => {
            // JSON cannot represent NaN or infinity, so they are left out here
            // and reported by `leaf_has_non_finite` instead. `total_cmp` orders
            // -0.0 before 0.0, as Arrow's comparison kernels do.
            let finite = || v.iter().copied().filter(|x| x.is_finite());
            (
                finite().min_by(f32::total_cmp).map(MinMaxValue::F32),
                finite().max_by(f32::total_cmp).map(MinMaxValue::F32),
            )
        }
        ColumnData::F64(v) => {
            // JSON cannot represent NaN or infinity, so they are left out here
            // and reported by `leaf_has_non_finite` instead. `total_cmp` orders
            // -0.0 before 0.0, as Arrow's comparison kernels do.
            let finite = || v.iter().copied().filter(|x| x.is_finite());
            (
                finite().min_by(f64::total_cmp).map(MinMaxValue::F64),
                finite().max_by(f64::total_cmp).map(MinMaxValue::F64),
            )
        }
        // Integer variants returned early above; only `Bytes` remains here and
        // carries no orderable min/max.
        _ => (None, None),
    }
}

/// Truncate a string to at most `STATS_TRUNCATE_BYTES` bytes, respecting
/// UTF-8 character boundaries.
fn truncate_str(s: &str) -> String {
    if s.len() <= STATS_TRUNCATE_BYTES {
        s.to_owned()
    } else {
        // Walk back to a valid UTF-8 boundary.
        let mut end = STATS_TRUNCATE_BYTES;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s[..end].to_owned()
    }
}

/// Encode binary data for storage: truncate then base64.
pub(crate) fn encode_binary_stat(b: &[u8]) -> String {
    use std::fmt::Write as FmtWrite;
    let slice = if b.len() > STATS_TRUNCATE_BYTES {
        &b[..STATS_TRUNCATE_BYTES]
    } else {
        b
    };
    // Simple base64 encoding without an external dep.
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(slice.len().div_ceil(3) * 4);
    for chunk in slice.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        let _ = write!(out, "{}", CHARS[(n >> 18) as usize] as char);
        let _ = write!(out, "{}", CHARS[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            let _ = write!(out, "{}", CHARS[((n >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            let _ = write!(out, "{}", CHARS[(n & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// One (min, max, null_count) triplet per physical leaf in declaration order.
pub(super) type LeafStats = Vec<(Option<MinMaxValue>, Option<MinMaxValue>, Option<u64>)>;

/// Compute per-leaf statistics for a `LogicalColumn` before it is decomposed
/// into `ColumnData` parts.
///
/// Returns one entry per physical field in the same order as
/// `logical_type.physical_fields()`. For non-leaf-bearing roles (e.g. the
/// `present` bitmap of a Nullable, offsets of a List) the entry has all
/// `None`s so the vector length always matches `physical_fields().len()`.
pub(super) fn compute_stats_for_logical_column(
    data: &LogicalColumn,
    lt: &LogicalType,
) -> LeafStats {
    match (data, lt) {
        // --- Primitive leaf ---
        (LogicalColumn::Primitive(d), _) => {
            let (mn, mx) = compute_min_max(d);
            vec![(mn, mx, Some(0))]
        }
        // --- Utf8 leaf ---
        (LogicalColumn::Utf8(strings), LogicalType::Utf8) => {
            // offsets physical field: no stats
            // data physical field: lex min/max on the strings
            let (mn, mx) = match (strings.iter().min(), strings.iter().max()) {
                (Some(min), Some(max)) => (
                    Some(MinMaxValue::Utf8(truncate_str(min))),
                    Some(MinMaxValue::Utf8(truncate_str(max))),
                ),
                _ => (None, None),
            };
            // [offsets, data]
            vec![(None, None, Some(0)), (mn, mx, Some(0))]
        }
        // --- Binary leaf ---
        (LogicalColumn::Binary(blobs), LogicalType::Binary) => {
            let min_blob = blobs.iter().min_by(|a, b| a.as_slice().cmp(b.as_slice()));
            let max_blob = blobs.iter().max_by(|a, b| a.as_slice().cmp(b.as_slice()));
            let (mn, mx) = match (min_blob, max_blob) {
                (Some(mn_b), Some(mx_b)) => (
                    Some(MinMaxValue::Binary(encode_binary_stat(mn_b))),
                    Some(MinMaxValue::Binary(encode_binary_stat(mx_b))),
                ),
                _ => (None, None),
            };
            vec![(None, None, Some(0)), (mn, mx, Some(0))]
        }
        // --- Dictionary{inner} ---
        (LogicalColumn::Dictionary { dictionary, .. }, LogicalType::Dictionary { inner }) => {
            // Delegate to the inner column's stats, then append no-stats for the indices leaf.
            let mut result = compute_stats_for_logical_column(dictionary, inner);
            result.push((None, None, Some(0))); // indices leaf
            result
        }
        // --- Struct: recurse into each field ---
        (
            LogicalColumn::Struct { fields: col_fields },
            LogicalType::Struct {
                fields: spec_fields,
            },
        ) => {
            let mut result = Vec::new();
            for ((_, col), spec) in col_fields.iter().zip(spec_fields.iter()) {
                result.extend(compute_stats_for_logical_column(col, &spec.logical_type));
            }
            result
        }
        // --- List: offsets (no stats) + inner leaves ---
        (LogicalColumn::List { values, .. }, LogicalType::List { inner }) => {
            let mut result = vec![(None, None, Some(0u64))]; // offsets
            result.extend(compute_stats_for_logical_column(values, inner));
            result
        }
        // --- Map: offsets (no stats) + key leaves + value leaves ---
        (LogicalColumn::Map { keys, values, .. }, LogicalType::Map { key, value }) => {
            let mut result = vec![(None, None, Some(0u64))]; // offsets
            result.extend(compute_stats_for_logical_column(keys, key));
            result.extend(compute_stats_for_logical_column(values, value));
            result
        }
        // --- Nullable (recursive): present bitmap (no stats) + inner leaves ---
        (LogicalColumn::Nullable { present, value }, LogicalType::Nullable { inner }) => {
            let null_count = present.iter().filter(|&&p| !p).count() as u64;
            let mut result = vec![(None, None, Some(null_count))]; // present bitmap
            // Inner stats are computed on the compacted (non-null) inner values.
            result.extend(compute_stats_for_logical_column(value, inner));
            result
        }
        // --- Union: tag (no stats) + per-variant leaves ---
        (
            LogicalColumn::Union {
                variants: col_variants,
                ..
            },
            LogicalType::Union {
                variants: spec_variants,
            },
        ) => {
            let mut result = vec![(None, None, Some(0u64))]; // tag
            for ((_, col), (_, spec_lt)) in col_variants.iter().zip(spec_variants.iter()) {
                result.extend(compute_stats_for_logical_column(col, spec_lt));
            }
            result
        }
        // --- Bool ---
        (LogicalColumn::Bool(values), LogicalType::Bool) => {
            let min = values.iter().min().map(|&v| MinMaxValue::Bool(v));
            let max = values.iter().max().map(|&v| MinMaxValue::Bool(v));
            vec![(min, max, Some(0))]
        }
        // --- Decimal128: two I64 leaves; stats on both raw halves.
        //     Store as typed Decimal128 variants for correct value-level comparison.
        (LogicalColumn::Decimal128 { values }, LogicalType::Decimal128 { precision, scale }) => {
            let (Some(min_v), Some(max_v)) =
                (values.iter().copied().min(), values.iter().copied().max())
            else {
                return vec![(None, None, Some(0u64)), (None, None, Some(0u64))];
            };
            let min_high = (min_v >> 64) as i64;
            let min_low = min_v as i64;
            let max_high = (max_v >> 64) as i64;
            let max_low = max_v as i64;
            // Both leaves carry the same min/max as typed Decimal128 values.
            // The high-word leaf gets the typed stat; the low-word leaf gets None
            // (the typed variant already encodes both halves unambiguously).
            let min_mmv = MinMaxValue::Decimal128 {
                high: min_high,
                low: min_low,
                precision: *precision,
                scale: *scale,
            };
            let max_mmv = MinMaxValue::Decimal128 {
                high: max_high,
                low: max_low,
                precision: *precision,
                scale: *scale,
            };
            vec![
                (Some(min_mmv), Some(max_mmv), Some(0)),
                (None, None, Some(0)),
            ]
        }
        // --- Date32 ---
        (LogicalColumn::Date32 { values }, LogicalType::Date { unit }) => {
            let (mn, mx) = match (values.iter().copied().min(), values.iter().copied().max()) {
                (Some(min_v), Some(max_v)) => (
                    Some(MinMaxValue::Date {
                        value: min_v as i64,
                        unit: *unit,
                    }),
                    Some(MinMaxValue::Date {
                        value: max_v as i64,
                        unit: *unit,
                    }),
                ),
                _ => (None, None),
            };
            vec![(mn, mx, Some(0))]
        }
        // --- Date64 ---
        (LogicalColumn::Date64 { values }, LogicalType::Date { unit }) => {
            let (mn, mx) = match (values.iter().copied().min(), values.iter().copied().max()) {
                (Some(min_v), Some(max_v)) => (
                    Some(MinMaxValue::Date {
                        value: min_v,
                        unit: *unit,
                    }),
                    Some(MinMaxValue::Date {
                        value: max_v,
                        unit: *unit,
                    }),
                ),
                _ => (None, None),
            };
            vec![(mn, mx, Some(0))]
        }
        // --- Datetime ---
        (LogicalColumn::Datetime { values }, LogicalType::Datetime { unit, timezone }) => {
            let (mn, mx) = match (values.iter().copied().min(), values.iter().copied().max()) {
                (Some(min_v), Some(max_v)) => (
                    Some(MinMaxValue::Datetime {
                        value: min_v,
                        unit: *unit,
                        timezone: timezone.clone(),
                    }),
                    Some(MinMaxValue::Datetime {
                        value: max_v,
                        unit: *unit,
                        timezone: timezone.clone(),
                    }),
                ),
                _ => (None, None),
            };
            vec![(mn, mx, Some(0))]
        }
        // --- Time, Duration ---
        (LogicalColumn::Time { values }, LogicalType::Time { unit }) => {
            let stat =
                |value: Option<&i64>| value.map(|&value| MinMaxValue::Time { value, unit: *unit });
            vec![(
                stat(values.iter().min()),
                stat(values.iter().max()),
                Some(0),
            )]
        }
        (LogicalColumn::Duration { values }, LogicalType::Duration { unit }) => {
            let stat = |value: Option<&i64>| {
                value.map(|&value| MinMaxValue::Duration { value, unit: *unit })
            };
            vec![(
                stat(values.iter().min()),
                stat(values.iter().max()),
                Some(0),
            )]
        }
        // --- Decimal256: the first leaf has the bounds of the whole values ---
        (LogicalColumn::Decimal256 { values }, LogicalType::Decimal256 { precision, scale }) => {
            let stat = |value: Option<&I256>| {
                value.map(|&value| MinMaxValue::Decimal256 {
                    value,
                    precision: *precision,
                    scale: *scale,
                })
            };
            let mut stats = vec![(None, None, Some(0)); 4];
            stats[0] = (
                stat(values.iter().min()),
                stat(values.iter().max()),
                Some(0),
            );
            stats
        }
        (LogicalColumn::Uuid(values), LogicalType::Uuid) => {
            let stat = |value: Option<&u128>| value.map(|&v| MinMaxValue::Uuid(v));
            vec![(
                stat(values.iter().min()),
                stat(values.iter().max()),
                Some(0),
            )]
        }
        // Fallback: produce None entries for each physical field.
        _ => lt
            .physical_fields()
            .iter()
            .map(|_| (None, None, None))
            .collect(),
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Verify `mmv_cmp` for `Decimal128`: same precision/scale → compare by value.
    #[test]
    fn mmv_cmp_decimal128_same_scale() {
        let small = MinMaxValue::Decimal128 {
            high: 0,
            low: 100,
            precision: 10,
            scale: 2,
        };
        let large = MinMaxValue::Decimal128 {
            high: 0,
            low: 200,
            precision: 10,
            scale: 2,
        };
        let neg = MinMaxValue::Decimal128 {
            high: -1,
            low: i64::MAX,
            precision: 10,
            scale: 2,
        };

        assert_eq!(mmv_cmp(&small, &small), std::cmp::Ordering::Equal);
        assert_eq!(mmv_cmp(&small, &large), std::cmp::Ordering::Less);
        assert_eq!(mmv_cmp(&large, &small), std::cmp::Ordering::Greater);
        // A negative i128 (high = -1 means the top 64 bits are all 1s in two's-complement).
        assert_eq!(mmv_cmp(&neg, &small), std::cmp::Ordering::Less);
    }

    /// Decimal128 with different precision/scale → discriminant fallback (Equal by discriminant).
    #[test]
    fn mmv_cmp_decimal128_different_scale_falls_back() {
        let a = MinMaxValue::Decimal128 {
            high: 0,
            low: 100,
            precision: 10,
            scale: 2,
        };
        let b = MinMaxValue::Decimal128 {
            high: 0,
            low: 200,
            precision: 12,
            scale: 4,
        };
        // Both have discriminant 12 → fallback compares discriminant(12) == discriminant(12) → Equal.
        assert_eq!(mmv_cmp(&a, &b), std::cmp::Ordering::Equal);
    }

    /// `Date` variants with same unit: compare by value.
    #[test]
    fn mmv_cmp_date_same_unit() {
        let d1 = MinMaxValue::Date {
            value: 100,
            unit: DateUnit::Days,
        };
        let d2 = MinMaxValue::Date {
            value: 200,
            unit: DateUnit::Days,
        };
        assert_eq!(mmv_cmp(&d1, &d2), std::cmp::Ordering::Less);
        assert_eq!(mmv_cmp(&d2, &d1), std::cmp::Ordering::Greater);
        assert_eq!(mmv_cmp(&d1, &d1), std::cmp::Ordering::Equal);
    }

    /// `Date` variants with different units: discriminant fallback → Equal.
    #[test]
    fn mmv_cmp_date_different_unit_falls_back() {
        let d_days = MinMaxValue::Date {
            value: 100,
            unit: DateUnit::Days,
        };
        let d_ms = MinMaxValue::Date {
            value: 100,
            unit: DateUnit::Millis,
        };
        // Both discriminant 13 → Equal on fallback.
        assert_eq!(mmv_cmp(&d_days, &d_ms), std::cmp::Ordering::Equal);
    }

    /// `Datetime` with same unit and timezone: compare by value.
    #[test]
    fn mmv_cmp_datetime_same_unit_tz() {
        let t1 = MinMaxValue::Datetime {
            value: 1_000,
            unit: TimeUnit::Millis,
            timezone: Some("UTC".into()),
        };
        let t2 = MinMaxValue::Datetime {
            value: 2_000,
            unit: TimeUnit::Millis,
            timezone: Some("UTC".into()),
        };
        assert_eq!(mmv_cmp(&t1, &t2), std::cmp::Ordering::Less);
        assert_eq!(mmv_cmp(&t2, &t1), std::cmp::Ordering::Greater);
        assert_eq!(mmv_cmp(&t1, &t1), std::cmp::Ordering::Equal);
    }

    /// `Datetime` with different unit: discriminant fallback → Equal.
    #[test]
    fn mmv_cmp_datetime_different_unit_falls_back() {
        let t_ms = MinMaxValue::Datetime {
            value: 1_000,
            unit: TimeUnit::Millis,
            timezone: None,
        };
        let t_us = MinMaxValue::Datetime {
            value: 1_000_000,
            unit: TimeUnit::Micros,
            timezone: None,
        };
        assert_eq!(mmv_cmp(&t_ms, &t_us), std::cmp::Ordering::Equal);
    }

    /// `Datetime` with different timezone: discriminant fallback → Equal.
    #[test]
    fn mmv_cmp_datetime_different_tz_falls_back() {
        let t_utc = MinMaxValue::Datetime {
            value: 1_000,
            unit: TimeUnit::Millis,
            timezone: Some("UTC".into()),
        };
        let t_ny = MinMaxValue::Datetime {
            value: 1_000,
            unit: TimeUnit::Millis,
            timezone: Some("America/New_York".into()),
        };
        assert_eq!(mmv_cmp(&t_utc, &t_ny), std::cmp::Ordering::Equal);
    }

    /// Cross-variant ordering uses discriminant.
    #[test]
    fn mmv_cmp_cross_variant() {
        let i8_val = MinMaxValue::I8(0);
        let i16_val = MinMaxValue::I16(0);
        // discriminant(I8) = 0 < discriminant(I16) = 1
        assert_eq!(mmv_cmp(&i8_val, &i16_val), std::cmp::Ordering::Less);
    }
}
