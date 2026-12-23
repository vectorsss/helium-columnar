//! `.he` file format — writer and reader.
//!
//! # Header, version and flags
//!
//! Every file begins with an 8-byte header: a stable 6-byte magic `b"HELIUM"`,
//! a 1-byte format generation (`version`), and a 1-byte `flags`. Matching the
//! magic first lets a reader recognise the file type and report an unsupported
//! generation rather than mistaking it for a foreign file.
//!
//! - `version` (byte 6) is bumped only on a core layout change an older reader
//!   cannot parse; a reader rejects a generation newer than it supports.
//! - `flags` (byte 7) is split into two nibbles. The **low nibble** holds
//!   *incompatible* features: an unknown set bit there means the reader cannot
//!   safely parse the file and must reject it. The **high nibble** holds
//!   *compatible* features an older reader can safely ignore. This is the
//!   forward-compatibility contract — it must stay fixed once shipped.
//!
//! Two storage modes are selected by a flag bit, not by separate versions:
//!
//! - **Self-contained** (`flags = 0x00`) — the schema JSON is embedded in the
//!   header. Emitted by [`HeliumWriter::new`].
//! - **Catalog / external-schema** (`flags` bit 0 set → `0x01`) — the header
//!   carries a 36-byte hash reference (32-byte BLAKE3 + 4-byte CRC32C) instead
//!   of an embedded schema; the reader resolves the hash via a caller-provided
//!   closure. Emitted by [`HeliumWriter::with_catalog_ref`].
//!
//! Bit 1 of the flags (`0x02`) says that some stripes store columns that repeat
//! together as a table of their distinct rows and a row number per row. See
//! [`Schema::with_column_groups`].
//!
//! In both modes the schema header (when present) and the footer JSON are
//! zstd-compressed, every physical column and the footer carry a CRC32C, and
//! readers reject any file whose CRC fails — errors include the column/stripe
//! context so a caller can isolate the bad byte range.
//!
//! # Self-contained binary layout
//!
//! ```text
//! [0..6]          magic = b"HELIUM"
//! [6]             version: u8
//! [7]             flags: u8  (0x00 = self-contained, 0x02 = with column groups)
//! [8..12]         schema_len: u32 LE        (length of the COMPRESSED schema bytes)
//! [12..12+S]      zstd-compressed schema JSON
//! [body_start..]  stripes laid out in order; each stripe is a contiguous run
//!                 of its logical columns' physical-column encoded bytes.
//! [..tail-20]     footer bytes (zstd-compressed); they hold the CRC32C of the
//!                 compressed schema bytes
//! [tail-20..-12]  footer_len: u64 LE  (= compressed byte length)
//! [tail-12..-8]   footer_crc32c: u32 LE  (CRC32C over the on-disk compressed bytes;
//!                 corruption is caught before decompression)
//! [tail-8..]      the 8-byte header, echoed as a completeness sentinel
//! ```
//!
//! # Catalog binary layout
//!
//! Same as self-contained except `flags` has bit 0 set and the `[8..12+S]`
//! region (`schema_len` + embedded schema JSON) is replaced by a fixed 36-byte
//! schema slot — 32-byte BLAKE3 hash + 4-byte CRC32C of the hash — which the
//! reader resolves to a `Schema` via a caller-provided closure.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::coder::{ColumnData, DataType};
use super::error::{HeliumError, Result};
use super::footer_stats::{
    ContainmentFilter, LeafStats, MinMaxValue, PhysicalColumnStats,
    compute_filters_for_logical_column, compute_stats_for_logical_column, equality_leaf,
    leaf_has_non_finite,
};
use super::parallel;
use super::pipeline::Pipeline;
use super::registry::{CoderRegistry, CoderSpec};
use super::rows::{
    DistinctRows, GROUP_OVERHEAD, can_group, distinct_rows, encode_row_numbers, number_values,
    take_rows,
};
use super::schema::{ColumnSpec, LogicalColumn, LogicalType, Schema, build_single_pipeline};

pub use super::footer_stats::{
    bloom_might_contain, filter_might_contain_mmv, min_max_value_to_hash_bytes,
};

/// Stable file-type magic — the first 6 bytes of every `.he` file, identical
/// across all format generations. A reader matches this first, so an unknown
/// generation surfaces as "unsupported version" rather than a foreign magic.
pub const MAGIC: &[u8; 6] = b"HELIUM";

/// On-disk format generation, written at byte 6 of the 8-byte header. Bumped
/// only when the core layout changes such that an older reader cannot parse it.
pub const FORMAT_VERSION: u8 = 1;

/// Highest format generation this build can read.
const MAX_FORMAT_VERSION: u8 = 1;

/// Header flags byte (byte 7). The layout splits into two halves so a reader
/// knows how to treat a flag it does not recognise:
/// - **low nibble = incompatible features**: if an unknown bit here is set, the
///   reader cannot safely parse the file and must reject it.
/// - **high nibble = compatible features**: an unknown bit here is additive and
///   safe to ignore (an older reader still reads the data correctly).
const FLAGS_INCOMPAT_MASK: u8 = 0b0000_1111;

/// Incompatible flag: the schema is stored externally (catalog mode) — the
/// header carries a hash slot instead of an embedded schema.
const FLAG_EXTERNAL_SCHEMA: u8 = 0b0000_0001;

/// Incompatible flag: some stripes have column groups.
const FLAG_COLUMN_GROUPS: u8 = 0b0000_0010;

/// Incompatible flags this build understands. A set incompatible bit outside
/// this set means the file uses a feature we cannot read.
const KNOWN_INCOMPAT_FLAGS: u8 = FLAG_EXTERNAL_SCHEMA | FLAG_COLUMN_GROUPS;

/// Build the 8-byte file header: `b"HELIUM"` (6) + version (1) + flags (1).
fn file_header(flags: u8) -> [u8; 8] {
    let mut h = [0u8; 8];
    h[..6].copy_from_slice(MAGIC);
    h[6] = FORMAT_VERSION;
    h[7] = flags;
    h
}

/// zstd compression level for the schema header bytes and the footer
/// JSON bytes. Level 3 is zstd's default — payloads are small and
/// entropy is high (lots of repeated tag names), so the marginal gain at
/// higher levels is tiny while encoding time grows. Frozen alongside the magic.
const SCHEMA_ZSTD_LEVEL: i32 = 3;

/// zstd compression level for the footer JSON bytes.
/// Same rationale as `SCHEMA_ZSTD_LEVEL`: small payload, high key repetition.
const FOOTER_ZSTD_LEVEL: i32 = 3;

/// Total size of the catalog-mode schema slot on disk: 32 bytes raw
/// BLAKE3 hash plus 4 bytes CRC32C of the hash bytes (LE).
pub const CATALOG_SCHEMA_SLOT_LEN: usize = 36;

/// Trait-object form of the catalog schema resolver — used internally by
/// `HeliumReader::new_inner` to avoid type-complexity lints on
/// `Option<&dyn Fn(...)>`.
type SchemaResolver<'a> = &'a dyn Fn(&blake3::Hash) -> Result<Schema>;

// ---------------------------------------------------------------------------
// Footer structures (optional fields use #[serde(default)] so footers written
// without stats/filters still parse)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Footer {
    /// CRC32C of the compressed schema in the header. Files in catalog mode do
    /// not have it, nor do files written before it was added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema_crc32c: Option<u32>,
    stripes: Vec<StripeIndex>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StripeIndex {
    row_count: u64,
    columns: Vec<LogicalLocation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<GroupLocation>,
}

/// Columns of a stripe that are stored as a table of their distinct rows. Their
/// entries in [`StripeIndex::columns`] hold the table, but statistics and filters
/// describe the whole column.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct GroupLocation {
    /// Positions in the schema.
    columns: Vec<usize>,
    /// Rows in the table.
    distinct: u64,
    /// The row of the table for every row of the stripe, as `U32`.
    offset: u64,
    length: u64,
    crc32c: u32,
    encoding: Vec<CoderSpec>,
}

impl GroupLocation {
    fn read_bytes<R: Read + Seek>(&self, inner: &mut R, body_start: u64) -> Result<Vec<u8>> {
        inner.seek(SeekFrom::Start(body_start + self.offset))?;
        let mut bytes = vec![0u8; self.length as usize];
        inner.read_exact(&mut bytes)?;
        let actual = crc32c::crc32c(&bytes);
        if actual != self.crc32c {
            return Err(corrupted_group(format!(
                "CRC32C mismatch: stored {:#x}, computed {actual:#x}",
                self.crc32c
            )));
        }
        Ok(bytes)
    }
}

fn corrupted_group(reason: String) -> HeliumError {
    HeliumError::Corrupted {
        coder: "<column group>".into(),
        reason,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LogicalLocation {
    physical: Vec<PhysicalLocation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PhysicalLocation {
    offset: u64,
    length: u64,
    /// CRC32C of the encoded bytes for this physical column. Always written by
    /// the writer; `#[serde(default)]` keeps deserialization total if absent.
    #[serde(default)]
    crc32c: u32,
    /// Minimum value for this physical column. `None` if the column was
    /// empty, all-null, all-NaN (for floats), or stats were disabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min: Option<MinMaxValue>,
    /// Maximum value for this physical column. `None` for the same reasons
    /// as `min`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<MinMaxValue>,
    /// Count of null/missing rows for this physical column. `None` if stats
    /// were disabled. Zero for non-nullable columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    null_count: Option<u64>,
    /// Whether a float leaf holds NaN or infinities, which `min`/`max` leave
    /// out. `None` for other types, or if stats were disabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    has_non_finite: Option<bool>,
    /// The leaf's distinct values, if there are few enough. While a file is
    /// being written this also holds Bloom filters, which [`write_tail`] moves
    /// out of the footer. Files written before Bloom filters had their own
    /// section keep them here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    filter: Option<ContainmentFilter>,
    /// Where the leaf's Bloom filter is stored, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bloom: Option<BloomLocation>,
}

/// A Bloom filter in the section between the column data and the footer.
///
/// The stored bytes are the bit array; its length gives the number of bits.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BloomLocation {
    /// Relative to the start of the body, like [`PhysicalLocation::offset`].
    offset: u64,
    length: u64,
    crc32c: u32,
    /// Number of hash functions.
    k: u8,
}

impl BloomLocation {
    fn read<R: Read + Seek>(&self, inner: &mut R, body_start: u64) -> Result<ContainmentFilter> {
        let corrupted = |reason: String| HeliumError::Corrupted {
            coder: "<bloom filter>".into(),
            reason,
        };
        let m = u32::try_from(self.length.saturating_mul(8))
            .ok()
            .filter(|&m| m > 0)
            .ok_or_else(|| corrupted(format!("invalid length {}", self.length)))?;
        inner.seek(SeekFrom::Start(body_start + self.offset))?;
        let mut bits = vec![0u8; self.length as usize];
        inner.read_exact(&mut bits)?;
        let actual = crc32c::crc32c(&bits);
        if actual != self.crc32c {
            return Err(corrupted(format!(
                "CRC32C mismatch: stored {:#x}, computed {actual:#x}",
                self.crc32c
            )));
        }
        Ok(ContainmentFilter::Bloom { bits, m, k: self.k })
    }
}

/// Write the schema into the header of a self-contained file, and return the
/// CRC32C that goes into the footer.
fn write_schema<W: Write>(dst: &mut W, schema: &Schema) -> Result<u32> {
    let compressed = zstd::encode_all(&schema.to_json()?[..], SCHEMA_ZSTD_LEVEL)
        .map_err(|e| HeliumError::Format(format!("zstd compress schema: {e}")))?;
    let schema_len: u32 = compressed
        .len()
        .try_into()
        .map_err(|_| HeliumError::Format("compressed schema exceeds u32 length".into()))?;
    dst.write_all(&schema_len.to_le_bytes())?;
    dst.write_all(&compressed)?;
    Ok(crc32c::crc32c(&compressed))
}

/// Write everything that follows the column data: the Bloom filters held in
/// `stripes`, the footer, and the trailer that echoes `header`.
///
/// The Bloom filters of one column are adjacent across stripes, because a query
/// needs all of them for the few columns it compares.
fn write_tail<W: Write + Seek>(
    dst: &mut W,
    body_start: u64,
    mut stripes: Vec<StripeIndex>,
    schema_crc32c: Option<u32>,
    header: &[u8; 8],
) -> Result<()> {
    let leaf_counts: Vec<usize> = stripes.first().map_or_else(Vec::new, |s| {
        s.columns.iter().map(|c| c.physical.len()).collect()
    });
    for (col, &leaves) in leaf_counts.iter().enumerate() {
        for leaf in 0..leaves {
            for stripe in &mut stripes {
                let loc = &mut stripe.columns[col].physical[leaf];
                if let Some(ContainmentFilter::Bloom { bits, k, .. }) = &loc.filter {
                    loc.bloom = Some(BloomLocation {
                        offset: dst.stream_position()? - body_start,
                        length: bits.len() as u64,
                        crc32c: crc32c::crc32c(bits),
                        k: *k,
                    });
                    dst.write_all(bits)?;
                    loc.filter = None;
                }
            }
        }
    }

    let footer_json = serde_json::to_vec(&Footer {
        schema_crc32c,
        stripes,
    })?;
    let footer_bytes = zstd::encode_all(&footer_json[..], FOOTER_ZSTD_LEVEL)
        .map_err(|e| HeliumError::Format(format!("zstd compress footer: {e}")))?;
    // The CRC is over the compressed bytes, so corruption is detected before
    // decompression.
    let footer_crc = crc32c::crc32c(&footer_bytes);
    dst.write_all(&footer_bytes)?;
    dst.write_all(&(footer_bytes.len() as u64).to_le_bytes())?;
    dst.write_all(&footer_crc.to_le_bytes())?;
    dst.write_all(header)?;
    dst.flush()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Validate the schema's pipelines and return them. Shared between the
/// self-contained and catalog-mode writer constructors.
fn resolve_and_validate_pipelines(
    schema: &Schema,
    registry: &CoderRegistry,
) -> Result<Vec<Vec<Pipeline>>> {
    let pipelines = schema.resolve_all(registry)?;
    for (spec, col_pipes) in schema.columns.iter().zip(pipelines.iter()) {
        for (field, pipe) in spec
            .logical_type
            .physical_fields()
            .iter()
            .zip(col_pipes.iter())
        {
            if pipe.output_type() != DataType::Bytes {
                return Err(HeliumError::Schema {
                    column: spec.name.clone(),
                    reason: format!(
                        "physical field '{}' pipeline must terminate in Bytes, got {:?}",
                        field.role,
                        pipe.output_type()
                    ),
                });
            }
        }
    }
    Ok(pipelines)
}

/// Writes a Helium `.he` file column-by-column, stripe-by-stripe.
///
/// Obtain one via [`HeliumWriter::new`]. Call [`write_column`] for every
/// column in every stripe, then [`finish_stripe`] between stripes, and
/// finally [`finish`] to flush the footer. Writing columns out of order or
/// omitting a column raises an error at [`finish_stripe`] time.
///
/// [`write_column`]: HeliumWriter::write_column
/// [`finish_stripe`]: HeliumWriter::finish_stripe
/// [`finish`]: HeliumWriter::finish
///
/// If the schema has [column groups](Schema::with_column_groups), their data is kept in
/// memory until the last column of a group is written, and [`finish`] overwrites a byte
/// of the header, so a file opened for appending does not work.
pub struct HeliumWriter<W: Write + Seek> {
    inner: W,
    schema: Schema,
    pipelines: Vec<Vec<Pipeline>>,
    column_index: HashMap<String, usize>,
    body_start: u64,
    current_written: Vec<Option<LogicalLocation>>,
    current_row_count: Option<usize>,
    stripes: Vec<StripeIndex>,
    stored: StoredLeaves,
    finished: bool,
    /// The 8-byte file header, echoed verbatim at the end of the file as a
    /// completeness sentinel. Mirrors the start header (`b"HELIUM"` + version +
    /// flags) so the reader can detect truncation.
    end_magic: [u8; 8],
    /// CRC32C of the schema in the header; `None` in catalog mode.
    schema_crc32c: Option<u32>,
    /// Whether to compute and embed per-column min/max statistics in the
    /// footer. Defaults to `true`. Disable via [`HeliumWriter::with_stats_disabled`].
    stats_enabled: bool,
    /// Whether to write equality filters at all. Defaults to `true`. Disable via
    /// [`HeliumWriter::with_filters_disabled`].
    filters_enabled: bool,
    /// Per column, whether a stripe with too many distinct values for an exact
    /// set gets a Bloom filter. See [`HeliumWriter::with_bloom_filters`].
    bloom_columns: Vec<bool>,
    /// How many threads [`HeliumWriter::write_columns`] may use.
    threads: usize,
    groups: Vec<ColumnGroup>,
    /// The locations of the groups in the current stripe.
    current_groups: Vec<GroupLocation>,
}

/// Columns that repeat together. See [`Schema::with_column_groups`].
struct ColumnGroup {
    /// Positions in the schema.
    columns: Vec<usize>,
    /// The columns of the current stripe that wait for the others.
    waiting: Vec<Option<LogicalColumn>>,
}

/// A group, encoded both ways.
struct EncodedGroup {
    columns: Vec<usize>,
    separate: Vec<Vec<EncodedLeaf>>,
    /// The distinct rows, by column. Empty if rows hardly repeat.
    table: Vec<Vec<EncodedLeaf>>,
    distinct: u64,
    row_numbers: Option<(Vec<CoderSpec>, Vec<u8>)>,
}

/// A part of a group to encode.
enum GroupJob<'a> {
    Column(ColumnEncoder<'a>, &'a LogicalColumn),
    Table(ColumnEncoder<'a>, &'a LogicalColumn, &'a DistinctRows),
    RowNumbers(&'a DistinctRows),
}

enum GroupPart {
    Column(Vec<EncodedLeaf>),
    Table(Vec<EncodedLeaf>),
    RowNumbers(Vec<CoderSpec>, Vec<u8>),
}

impl GroupJob<'_> {
    fn run(self) -> Result<GroupPart> {
        Ok(match self {
            Self::Column(encoder, data) => GroupPart::Column(encoder.encode(data.clone())?),
            Self::Table(mut encoder, data, rows) => {
                encoder.stats = false;
                encoder.filters = false;
                GroupPart::Table(encoder.encode(take_rows(data, &rows.first)?)?)
            }
            Self::RowNumbers(rows) => {
                let (encoding, ids) = encode_row_numbers(rows, 1)?;
                GroupPart::RowNumbers(encoding, ids)
            }
        })
    }
}

/// Everything needed to encode one column, without access to the file.
struct ColumnEncoder<'a> {
    spec: &'a ColumnSpec,
    pipelines: &'a [Pipeline],
    stats: bool,
    filters: bool,
    bloom: bool,
}

/// What [`HeliumWriter::write_columns`] prepares on its threads.
enum Prepared {
    Encoded(Vec<EncodedLeaf>),
    /// Encoded when the group is complete.
    ForGroup(LogicalColumn),
}

/// One physical column, ready to be written.
struct EncodedLeaf {
    bytes: Vec<u8>,
    hash: blake3::Hash,
    /// `offset` is set when the bytes are written.
    location: PhysicalLocation,
}

/// Where the encoded leaves of a file are, by the hash of their bytes.
///
/// Equal leaves are stored once and share the offset. This is common: columns that
/// are measured together are null in the same rows, so their null flags are equal,
/// and a column that never changes is the same in every stripe.
#[derive(Default)]
struct StoredLeaves(HashMap<blake3::Hash, u64>);

impl StoredLeaves {
    /// How many bytes writing `leaves` would add to the file.
    fn added_bytes<'a>(&self, leaves: impl Iterator<Item = &'a EncodedLeaf>) -> u64 {
        let mut new = HashSet::new();
        leaves
            .filter(|leaf| !self.0.contains_key(&leaf.hash) && new.insert(leaf.hash))
            .map(|leaf| leaf.location.length)
            .sum()
    }

    /// Write `bytes` unless the file has them already. Returns their offset from the
    /// start of the body.
    fn write<W: Write + Seek>(
        &mut self,
        dst: &mut W,
        body_start: u64,
        bytes: &[u8],
        hash: blake3::Hash,
    ) -> Result<u64> {
        if let Some(&offset) = self.0.get(&hash) {
            return Ok(offset);
        }
        let offset = dst.stream_position()? - body_start;
        dst.write_all(bytes)?;
        self.0.insert(hash, offset);
        Ok(offset)
    }
}

impl ColumnEncoder<'_> {
    fn encode(&self, data: LogicalColumn) -> Result<Vec<EncodedLeaf>> {
        let error = |reason: String| HeliumError::Schema {
            column: self.spec.name.clone(),
            reason,
        };
        let logical_type = &self.spec.logical_type;

        // Statistics and filters need the typed values, so compute them before
        // decomposing the column.
        let leaf_stats: Option<LeafStats> = self
            .stats
            .then(|| compute_stats_for_logical_column(&data, logical_type));
        let leaf_filters: Option<Vec<Option<ContainmentFilter>>> = self
            .filters
            .then(|| compute_filters_for_logical_column(&data, logical_type, self.bloom));

        let parts = data.decompose(logical_type).map_err(|e| match e {
            HeliumError::Schema { reason, .. } => error(reason),
            other => other,
        })?;
        if parts.len() != self.pipelines.len() {
            return Err(error(format!(
                "decomposed to {} physical parts but schema has {} pipelines",
                parts.len(),
                self.pipelines.len()
            )));
        }

        let mut leaves = Vec::with_capacity(parts.len());
        for (i, (part, pipeline)) in parts.into_iter().zip(self.pipelines).enumerate() {
            let has_non_finite = if self.stats {
                leaf_has_non_finite(&part)
            } else {
                None
            };
            let encoded = pipeline.encode(part).map_err(|e| error(e.to_string()))?;
            let ColumnData::Bytes(bytes) = encoded else {
                unreachable!("pipeline output type validated as Bytes in new()");
            };
            let (min, max, null_count) = leaf_stats
                .as_ref()
                .and_then(|s| s.get(i))
                .cloned()
                .unwrap_or((None, None, None));
            let filter = leaf_filters
                .as_ref()
                .and_then(|f| f.get(i))
                .and_then(|f| f.clone());
            leaves.push(EncodedLeaf {
                location: PhysicalLocation {
                    offset: 0,
                    length: bytes.len() as u64,
                    crc32c: crc32c::crc32c(&bytes),
                    min,
                    max,
                    null_count,
                    has_non_finite,
                    filter,
                    bloom: None,
                },
                hash: blake3::hash(&bytes),
                bytes,
            });
        }
        Ok(leaves)
    }
}

impl<W: Write + Seek> fmt::Debug for HeliumWriter<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeliumWriter")
            .field("schema", &self.schema)
            .field("current_row_count", &self.current_row_count)
            .field("stripes_so_far", &self.stripes.len())
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl<W: Write + Seek> HeliumWriter<W> {
    /// Open a writer that emits self-contained magic + zstd-compressed schema
    /// JSON in the header and zstd-compressed footer JSON (the default
    /// single-file mode).
    pub fn new(mut inner: W, schema: Schema, registry: &CoderRegistry) -> Result<Self> {
        schema.validate()?;
        let pipelines = resolve_and_validate_pipelines(&schema, registry)?;

        // Self-contained mode: no flags set. Schema JSON is zstd-compressed
        // before being embedded; the compressed length is what the schema_len
        // field on disk reports.
        let header = file_header(0);
        inner.write_all(&header)?;
        let schema_crc32c = write_schema(&mut inner, &schema)?;

        Self::finish_init(inner, schema, pipelines, header, Some(schema_crc32c))
    }

    /// Open a writer that emits **catalog-mode magic** + a 36-byte schema
    /// slot (32-byte BLAKE3 hash + 4-byte CRC32C of those bytes). The actual
    /// schema is *not* embedded; readers must resolve the hash via
    /// [`HeliumReader::new_with_resolver`] backed by a catalog directory.
    ///
    /// This constructor takes the schema **and** the precomputed hash
    /// separately:
    /// - `schema` is needed in-memory for column write-time validation,
    ///   `physical_fields()` decomposition, and per-leaf pipeline construction.
    /// - `schema_hash` is the on-disk identity — the writer embeds it in the
    ///   catalog-mode schema slot. The caller is responsible for computing the
    ///   hash via the catalog canonicalizer. helium-core does not depend
    ///   on the canonicalizer to keep the format-only surface clean.
    ///
    /// Convenience: use [`crate::catalog::Catalog::open_writer`],
    /// which canonicalizes and registers the schema, then forwards here.
    ///
    /// Default writer behaviour (`HeliumWriter::new`) is unchanged: catalog
    /// mode is **opt-in**.
    pub fn with_catalog_ref(
        mut inner: W,
        schema: Schema,
        schema_hash: blake3::Hash,
        registry: &CoderRegistry,
    ) -> Result<Self> {
        schema.validate()?;

        // Assert the caller-supplied hash matches the schema's canonical hash.
        // Catches the most likely caller bug —
        // passing a hash for the wrong schema, which would silently produce a
        // .he file that resolves to the wrong schema in the catalog.
        let expected_hash = super::canonicalize::schema_hash(&schema)?;
        if expected_hash != schema_hash {
            return Err(HeliumError::Schema {
                column: "<header>".into(),
                reason: format!(
                    "schema_hash {} passed to HeliumWriter::with_catalog_ref does not \
                     match canonicalize_and_hash(&schema) = {}",
                    schema_hash.to_hex(),
                    expected_hash.to_hex(),
                ),
            });
        }

        let pipelines = resolve_and_validate_pipelines(&schema, registry)?;

        // Catalog mode: the external-schema flag, then a 36-byte schema slot
        // = 32-byte BLAKE3 hash + 4-byte CRC32C of those bytes.
        let header = file_header(FLAG_EXTERNAL_SCHEMA);
        inner.write_all(&header)?;
        let hash_bytes: &[u8; 32] = schema_hash.as_bytes();
        inner.write_all(hash_bytes)?;
        let crc = crc32c::crc32c(hash_bytes);
        inner.write_all(&crc.to_le_bytes())?;

        Self::finish_init(inner, schema, pipelines, header, None)
    }

    /// Finish initialization after the version-specific header has been
    /// written. Computes `body_start`, builds the column-name index, and
    /// constructs the writer.
    fn finish_init(
        mut inner: W,
        schema: Schema,
        pipelines: Vec<Vec<Pipeline>>,
        end_magic: [u8; 8],
        schema_crc32c: Option<u32>,
    ) -> Result<Self> {
        let body_start = inner.stream_position()?;
        let column_index = schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        let n = schema.columns.len();
        let groups = schema.column_group_positions()?.into_iter();
        let groups = groups.map(|columns| ColumnGroup {
            waiting: vec![None; columns.len()],
            columns,
        });
        let groups = groups.collect();

        Ok(Self {
            inner,
            schema,
            pipelines,
            column_index,
            body_start,
            current_written: vec![None; n],
            current_row_count: None,
            stripes: Vec::new(),
            stored: StoredLeaves::default(),
            finished: false,
            end_magic,
            schema_crc32c,
            stats_enabled: true,
            filters_enabled: true,
            bloom_columns: vec![false; n],
            threads: parallel::default_threads(),
            groups,
            current_groups: Vec::new(),
        })
    }

    /// Returns the schema this writer was constructed with.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Disable per-column min/max statistics writing.
    ///
    /// When disabled the footer grows by no stats overhead, but no predicate
    /// pushdown information is available to readers. Default is stats-on.
    ///
    /// Must be called before the first [`write_column`] call to take effect.
    ///
    /// [`write_column`]: HeliumWriter::write_column
    pub fn with_stats_disabled(mut self) -> Self {
        self.stats_enabled = false;
        self
    }

    /// Write Bloom filters for `columns`, so `WHERE col = x` and
    /// `WHERE col IN (...)` can skip stripes that do not contain the value.
    ///
    /// Ask for this on columns with many distinct values that are looked up by
    /// value, such as subscriber or session IDs. Columns with few distinct
    /// values do not need it: any stripe where a column has at most 256 gets an
    /// exact set by default. Range predicates use min/max and do not need it
    /// either.
    ///
    /// A filter costs about 1.2 bytes per distinct value per stripe, which on a
    /// well-compressed column can exceed the column itself. It is stored outside
    /// the footer and read only by queries that compare the column.
    ///
    /// Must be called before the first [`write_column`] call to take effect, and
    /// has no effect together with [`with_filters_disabled`].
    ///
    /// # Errors
    ///
    /// Returns [`HeliumError::Schema`] if a column is not in the schema, or if
    /// its type has no single value per row to compare: nested types other than
    /// `Nullable` and `Dictionary`, and `Decimal128`.
    ///
    /// [`write_column`]: HeliumWriter::write_column
    /// [`with_filters_disabled`]: HeliumWriter::with_filters_disabled
    pub fn with_bloom_filters<S: AsRef<str>>(mut self, columns: &[S]) -> Result<Self> {
        for name in columns {
            let name = name.as_ref();
            let err = |reason: &str| HeliumError::Schema {
                column: name.into(),
                reason: reason.into(),
            };
            let &idx = self
                .column_index
                .get(name)
                .ok_or_else(|| err("column not in schema"))?;
            if equality_leaf(&self.schema.columns[idx].logical_type).is_none() {
                return Err(err("columns of this type cannot have a Bloom filter"));
            }
            self.bloom_columns[idx] = true;
        }
        Ok(self)
    }

    /// Write no equality filters: neither the sets of distinct values that
    /// columns get by default, nor Bloom filters.
    ///
    /// `WHERE col = x` / `WHERE col IN (...)` can then skip stripes only by
    /// min/max. Range pushdown (`WHERE col > x`) is **not** affected.
    ///
    /// Must be called before the first [`write_column`] call to take effect.
    ///
    /// [`write_column`]: HeliumWriter::write_column
    pub fn with_filters_disabled(mut self) -> Self {
        self.filters_enabled = false;
        self
    }

    /// Limit the threads that [`write_columns`] uses. The default is one per CPU.
    ///
    /// [`write_columns`]: HeliumWriter::write_columns
    pub fn with_threads(mut self, threads: usize) -> Self {
        self.threads = threads.max(1);
        self
    }

    /// Encode one logical column and write it to the current stripe.
    ///
    /// Each column must be written exactly once per stripe. Call
    /// [`finish_stripe`] after all columns have been written to commit the
    /// stripe to disk.
    ///
    /// [`finish_stripe`]: HeliumWriter::finish_stripe
    pub fn write_column(&mut self, name: &str, data: LogicalColumn) -> Result<()> {
        let idx = self.unwritten_column(name)?;
        self.check_row_count(name, data.row_count())?;
        if self.group_slot(idx).is_some() {
            self.add_to_group(idx, data);
            return match self.encode_complete_groups()?.pop() {
                Some(group) => self.append_group(group),
                None => Ok(()),
            };
        }
        let encoded = self.column_encoder(idx).encode(data)?;
        self.append_column(idx, encoded)
    }

    /// Encode several columns of the current stripe on several threads and write them
    /// in the given order. The file is the same as after calling [`write_column`] for
    /// each of them.
    ///
    /// Each column comes as a function that returns its data. It runs on the same
    /// thread as the encoding, so that preparing the data is done in parallel too, and
    /// only the columns being encoded, and those of incomplete groups, need to be in
    /// memory.
    ///
    /// ```
    /// use helium::{
    ///     CoderRegistry, CoderSpec, ColumnData, ColumnSpec, DataType, HeliumWriter,
    ///     LogicalColumn, Schema,
    /// };
    ///
    /// let names = ["a", "b", "c"];
    /// let spec = |name| ColumnSpec::primitive(name, DataType::I64, vec![CoderSpec::new("pcodec")]);
    /// let schema = Schema::new(names.map(spec).to_vec());
    /// let file = std::io::Cursor::new(Vec::new());
    /// let mut writer = HeliumWriter::new(file, schema, &CoderRegistry::default())?;
    /// let column = || Ok(LogicalColumn::Primitive(ColumnData::I64((0..1000).collect())));
    /// writer.write_columns(names.map(|name| (name, column)).into())?;
    /// writer.finish()?;
    /// # Ok::<(), helium::HeliumError>(())
    /// ```
    ///
    /// [`write_column`]: HeliumWriter::write_column
    pub fn write_columns<F>(&mut self, columns: Vec<(&str, F)>) -> Result<()>
    where
        F: FnOnce() -> Result<LogicalColumn> + Send,
    {
        let mut jobs = Vec::with_capacity(columns.len());
        let mut names = Vec::with_capacity(columns.len());
        for (name, data) in columns {
            let idx = self.unwritten_column(name)?;
            let encoder = match self.group_slot(idx) {
                Some(_) => None,
                None => Some(self.column_encoder(idx)),
            };
            jobs.push((encoder, data));
            names.push((name, idx));
        }
        let encode = |(encoder, data): (Option<ColumnEncoder<'_>>, F)| -> Result<_> {
            let data = data()?;
            Ok(match encoder {
                Some(encoder) => (data.row_count(), Prepared::Encoded(encoder.encode(data)?)),
                None => (data.row_count(), Prepared::ForGroup(data)),
            })
        };
        let encoded = parallel::map(jobs, self.threads, encode);
        let mut columns = Vec::with_capacity(names.len());
        for ((name, idx), result) in names.into_iter().zip(encoded) {
            let (rows, prepared) = result?;
            // A name may be in the list twice.
            self.unwritten_column(name)?;
            self.check_row_count(name, rows)?;
            match prepared {
                Prepared::Encoded(leaves) => columns.push((name, idx, Some(leaves))),
                Prepared::ForGroup(data) => {
                    self.add_to_group(idx, data);
                    columns.push((name, idx, None));
                }
            }
        }
        // A group is written in the place of its last column.
        let mut groups = Vec::new();
        for group in self.encode_complete_groups()? {
            let last = columns
                .iter()
                .rposition(|(_, i, _)| group.columns.contains(i));
            groups.push((last, group));
        }
        for (i, (name, idx, leaves)) in columns.into_iter().enumerate() {
            if let Some(leaves) = leaves {
                self.unwritten_column(name)?;
                self.append_column(idx, leaves)?;
            } else if let Some(group) = groups.iter().position(|(last, _)| *last == Some(i)) {
                self.append_group(groups.swap_remove(group).1)?;
            }
        }
        Ok(())
    }

    /// The index of a column that the current stripe does not have yet.
    fn unwritten_column(&self, name: &str) -> Result<usize> {
        if self.finished {
            return Err(HeliumError::Format("writer already finished".into()));
        }
        let idx = *self
            .column_index
            .get(name)
            .ok_or_else(|| HeliumError::Schema {
                column: name.into(),
                reason: "column not in schema".into(),
            })?;
        let waiting = self
            .group_slot(idx)
            .is_some_and(|(group, slot)| self.groups[group].waiting[slot].is_some());
        if waiting || self.current_written[idx].is_some() {
            return Err(HeliumError::Schema {
                column: name.into(),
                reason: "column written twice in the current stripe".into(),
            });
        }
        Ok(idx)
    }

    /// All columns of a stripe must have as many rows as the first.
    fn check_row_count(&mut self, name: &str, rows: usize) -> Result<()> {
        let expected = *self.current_row_count.get_or_insert(rows);
        if rows != expected {
            return Err(HeliumError::Schema {
                column: name.into(),
                reason: format!("row count {rows} != first column's {expected} in this stripe"),
            });
        }
        Ok(())
    }

    fn column_encoder(&self, idx: usize) -> ColumnEncoder<'_> {
        ColumnEncoder {
            spec: &self.schema.columns[idx],
            pipelines: &self.pipelines[idx],
            stats: self.stats_enabled,
            filters: self.filters_enabled,
            bloom: self.bloom_columns[idx],
        }
    }

    fn append_column(&mut self, idx: usize, encoded: Vec<EncodedLeaf>) -> Result<()> {
        let mut physical = Vec::with_capacity(encoded.len());
        for mut leaf in encoded {
            leaf.location.offset =
                self.stored
                    .write(&mut self.inner, self.body_start, &leaf.bytes, leaf.hash)?;
            physical.push(leaf.location);
        }
        self.current_written[idx] = Some(LogicalLocation { physical });
        Ok(())
    }

    /// The group of a column, and its place there.
    fn group_slot(&self, idx: usize) -> Option<(usize, usize)> {
        self.groups.iter().enumerate().find_map(|(group, g)| {
            let slot = g.columns.iter().position(|&column| column == idx)?;
            Some((group, slot))
        })
    }

    /// Keep a column until its group is complete.
    fn add_to_group(&mut self, idx: usize, data: LogicalColumn) {
        if let Some((group, slot)) = self.group_slot(idx) {
            self.groups[group].waiting[slot] = Some(data);
        }
    }

    /// Encode the groups that have all their columns, and stop keeping their data.
    fn encode_complete_groups(&mut self) -> Result<Vec<EncodedGroup>> {
        let mut groups = Vec::new();
        for group in &mut self.groups {
            if group.waiting.iter().all(Option::is_some) {
                let data: Vec<_> = group.waiting.iter_mut().filter_map(Option::take).collect();
                groups.push((group.columns.clone(), data));
            }
        }
        if groups.is_empty() {
            return Ok(Vec::new());
        }

        let all = groups.iter().flat_map(|(_, data)| data).collect();
        let mut numbered = parallel::map(all, self.threads, number_values).into_iter();
        let numbered = groups.iter().map(|(columns, _)| {
            let numbered = numbered.by_ref().take(columns.len());
            numbered.collect::<Vec<_>>()
        });
        let distinct = parallel::map(numbered.collect(), self.threads, |numbered| {
            let numbered: Option<Vec<_>> = numbered.iter().map(Option::as_deref).collect();
            distinct_rows(&numbered?)
        });

        // Encode everything both ways at once, so that no thread waits for a long column.
        let mut jobs = Vec::new();
        for ((columns, data), distinct) in groups.iter().zip(&distinct) {
            let encoders = || {
                columns
                    .iter()
                    .map(|&idx| self.column_encoder(idx))
                    .zip(data)
            };
            jobs.extend(encoders().map(|(encoder, data)| GroupJob::Column(encoder, data)));
            if let Some(rows) = distinct {
                let table = encoders();
                jobs.extend(table.map(|(encoder, data)| GroupJob::Table(encoder, data, rows)));
                jobs.push(GroupJob::RowNumbers(rows));
            }
        }
        let encoded = parallel::map(jobs, self.threads, GroupJob::run);
        let encoded = encoded.into_iter().collect::<Result<Vec<_>>>()?;

        let mut encoded = encoded.into_iter();
        let mut results = Vec::with_capacity(groups.len());
        for ((columns, _), distinct) in groups.into_iter().zip(&distinct) {
            let mut group = EncodedGroup {
                separate: Vec::with_capacity(columns.len()),
                table: Vec::new(),
                distinct: 0,
                row_numbers: None,
                columns,
            };
            let mut jobs = group.columns.len();
            if let Some(rows) = distinct {
                group.distinct = rows.first.len() as u64;
                jobs = 2 * jobs + 1;
            }
            for part in encoded.by_ref().take(jobs) {
                match part {
                    GroupPart::Column(leaves) => group.separate.push(leaves),
                    GroupPart::Table(leaves) => group.table.push(leaves),
                    GroupPart::RowNumbers(encoding, ids) => {
                        group.row_numbers = Some((encoding, ids));
                    }
                }
            }
            results.push(group);
        }
        Ok(results)
    }

    /// Write a group as a table of its distinct rows if that is smaller, and as separate
    /// columns if not.
    fn append_group(&mut self, group: EncodedGroup) -> Result<()> {
        let EncodedGroup {
            columns,
            mut separate,
            table,
            distinct,
            row_numbers,
        } = group;
        if let Some((encoding, ids)) = row_numbers {
            let grouped = self.stored.added_bytes(table.iter().flatten()) + ids.len() as u64;
            let alone = self.stored.added_bytes(separate.iter().flatten());
            if grouped + GROUP_OVERHEAD < alone {
                let table = table.into_iter().flatten();
                for (leaf, table) in separate.iter_mut().flatten().zip(table) {
                    // Statistics come from the whole column.
                    leaf.location.length = table.location.length;
                    leaf.location.crc32c = table.location.crc32c;
                    leaf.hash = table.hash;
                    leaf.bytes = table.bytes;
                }
                let hash = blake3::hash(&ids);
                let offset = self
                    .stored
                    .write(&mut self.inner, self.body_start, &ids, hash)?;
                self.current_groups.push(GroupLocation {
                    columns: columns.clone(),
                    distinct,
                    offset,
                    length: ids.len() as u64,
                    crc32c: crc32c::crc32c(&ids),
                    encoding,
                });
            }
        }
        for (idx, leaves) in columns.into_iter().zip(separate) {
            self.append_column(idx, leaves)?;
        }
        Ok(())
    }

    /// Close the current stripe and start a new one. All columns must have
    /// been written in the current stripe. After this call the writer
    /// accepts `write_column` again for the next stripe.
    pub fn finish_stripe(&mut self) -> Result<()> {
        if self.finished {
            return Err(HeliumError::Format("writer already finished".into()));
        }
        for (i, loc) in self.current_written.iter().enumerate() {
            let waiting = self
                .group_slot(i)
                .is_some_and(|(group, slot)| self.groups[group].waiting[slot].is_some());
            if loc.is_none() && !waiting {
                return Err(HeliumError::Schema {
                    column: self.schema.columns[i].name.clone(),
                    reason: "column missing from current stripe".into(),
                });
            }
        }
        let row_count = self.current_row_count.unwrap_or(0) as u64;
        // All entries are Some — verified by the loop above.
        let columns: Vec<LogicalLocation> = self
            .current_written
            .iter_mut()
            .filter_map(Option::take)
            .collect();
        self.stripes.push(StripeIndex {
            row_count,
            columns,
            groups: std::mem::take(&mut self.current_groups),
        });
        self.current_row_count = None;
        Ok(())
    }

    /// Finalize. If there is an in-progress stripe (at least one column
    /// written since the last boundary) it is finalized first.
    pub fn finish(mut self) -> Result<W> {
        let mut waiting = self.groups.iter().flat_map(|group| &group.waiting);
        let has_in_progress = self.current_written.iter().any(|w| w.is_some())
            || waiting.any(|column| column.is_some());
        if has_in_progress || self.stripes.is_empty() {
            self.finish_stripe()?;
        }

        let stripes = std::mem::take(&mut self.stripes);
        if stripes.iter().any(|stripe| !stripe.groups.is_empty()) {
            self.end_magic[7] |= FLAG_COLUMN_GROUPS;
            let end = self.inner.stream_position()?;
            self.inner.seek(SeekFrom::Start(7))?;
            self.inner.write_all(&self.end_magic[7..])?;
            self.inner.seek(SeekFrom::Start(end))?;
        }
        write_tail(
            &mut self.inner,
            self.body_start,
            stripes,
            self.schema_crc32c,
            &self.end_magic,
        )?;
        self.finished = true;
        Ok(self.inner)
    }
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

/// Reads a Helium `.he` file column-by-column, stripe-by-stripe.
///
/// Obtain one via [`HeliumReader::new`]. Call [`read_column`] to decode a
/// full logical column across all stripes, or [`read_column_at_stripe`] for a
/// single stripe.
///
/// [`read_column`]: HeliumReader::read_column
/// [`read_column_at_stripe`]: HeliumReader::read_column_at_stripe
pub struct HeliumReader<R: Read + Seek> {
    inner: R,
    meta: Arc<MetadataInner>,
    /// Row numbers of column groups, by their place in the file. All columns of a
    /// group need the same ones.
    row_numbers: HashMap<(u64, u64), Arc<Vec<u32>>>,
}

/// How many row numbers a reader keeps: 64 MB. Beyond that it starts again.
const MAX_ROW_NUMBERS: usize = 16 << 20;

/// The parsed header and footer of a `.he` file.
///
/// Parsing them dominates the cost of opening a file: the footer holds an entry
/// per stripe per physical column, including statistics and filters. A caller
/// that needs several readers over one file (for example one per stripe, on
/// different threads) should open it once, take [`HeliumReader::metadata`], and
/// build the others with [`HeliumReader::from_metadata`].
///
/// Cloning only bumps a reference count.
#[derive(Clone)]
pub struct FileMetadata(Arc<MetadataInner>);

impl FileMetadata {
    /// The file's schema.
    pub fn schema(&self) -> &Schema {
        &self.0.schema
    }
}

impl fmt::Debug for FileMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileMetadata")
            .field("columns", &self.0.schema.columns.len())
            .field("stripes", &self.0.stripes.len())
            .field("file_len", &self.0.file_len)
            .finish_non_exhaustive()
    }
}

struct MetadataInner {
    schema: Schema,
    pipelines: Vec<Vec<Pipeline>>,
    body_start: u64,
    /// Total file size in bytes at open time. Used by
    /// [`HeliumReader::region_sizes`] and to detect a replaced file in
    /// [`HeliumReader::from_metadata`].
    file_len: u64,
    /// On-disk byte length of the (zstd-compressed) footer payload.
    footer_len: u64,
    stripes: Vec<StripeIndex>,
    /// Pipelines of the row numbers, per stripe and group.
    group_pipelines: Vec<Vec<Pipeline>>,
    /// On-disk format generation (header byte 6).
    version: u8,
    /// Whether the schema is stored externally (catalog mode).
    external_schema: bool,
}

impl<R: Read + Seek> fmt::Debug for HeliumReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeliumReader")
            .field("schema", &self.meta.schema)
            .field("version", &self.meta.version)
            .field("stripes", &self.meta.stripes.len())
            .field("total_rows", &self.row_count())
            .finish_non_exhaustive()
    }
}

impl<R: Read + Seek> HeliumReader<R> {
    /// Open a self-contained `.he` file (schema embedded in the header).
    ///
    /// **Catalog-mode files (external schema, opt-in) require
    /// [`new_with_resolver`].** Such a file seen by this constructor surfaces as
    /// `HeliumError::Format("catalog-mode file requires a schema resolver but none was provided")`
    /// — never silent corruption.
    ///
    /// [`new_with_resolver`]: HeliumReader::new_with_resolver
    pub fn new(inner: R, registry: &CoderRegistry) -> Result<Self> {
        Self::new_inner(inner, registry, None)
    }

    /// Open a `.he` file with a schema resolver for catalog-mode files.
    ///
    /// For self-contained files the resolver is ignored — the schema is embedded
    /// in the header. For catalog-mode files, the resolver is called with the
    /// 32-byte BLAKE3 hash from the schema slot and must return the matching
    /// `Schema` (typically by looking it up in a catalog directory).
    ///
    /// Resolver-returned errors propagate as-is.
    pub fn new_with_resolver<F>(inner: R, registry: &CoderRegistry, resolver: F) -> Result<Self>
    where
        F: Fn(&blake3::Hash) -> Result<Schema>,
    {
        Self::new_inner(inner, registry, Some(&resolver))
    }

    fn new_inner(
        mut inner: R,
        registry: &CoderRegistry,
        resolver: Option<SchemaResolver<'_>>,
    ) -> Result<Self> {
        // 8-byte header: b"HELIUM" (6) + version (1) + flags (1).
        let mut header = [0u8; 8];
        inner
            .read_exact(&mut header)
            .map_err(|e| HeliumError::Format(format!("cannot read file header: {e}")))?;
        if &header[..6] != MAGIC {
            return Err(HeliumError::Format(format!(
                "not a Helium file: bad magic {:02x?}",
                &header[..6]
            )));
        }
        let version = header[6];
        if version == 0 || version > MAX_FORMAT_VERSION {
            return Err(HeliumError::Format(format!(
                "unsupported .he format generation {version}: this build reads up to \
                 {MAX_FORMAT_VERSION} — regenerate the file from source"
            )));
        }
        let flags = header[7];
        // An incompatible flag we don't understand means we cannot parse the
        // file safely; compatible (high-nibble) flags are ignored if unknown.
        let unknown_incompat = flags & FLAGS_INCOMPAT_MASK & !KNOWN_INCOMPAT_FLAGS;
        if unknown_incompat != 0 {
            return Err(HeliumError::Format(format!(
                "unsupported .he format features (incompatible flags {unknown_incompat:#010b}) \
                 — regenerate the file from source"
            )));
        }
        let external_schema = flags & FLAG_EXTERNAL_SCHEMA != 0;

        // The checksum of an embedded schema is in the footer. Until that is read,
        // keep an error in the schema, which the checksum explains better.
        let (schema, schema_crc32c) = if external_schema {
            // Catalog mode: a 36-byte schema slot (32-byte BLAKE3 + 4-byte
            // CRC32C of the hash), resolved out-of-band via the resolver.
            let resolver = resolver.ok_or_else(|| {
                HeliumError::Format(
                    "catalog-mode file requires a schema resolver but none was provided".into(),
                )
            })?;
            let mut slot = [0u8; CATALOG_SCHEMA_SLOT_LEN];
            inner.read_exact(&mut slot)?;
            let mut hash_bytes = [0u8; 32];
            hash_bytes.copy_from_slice(&slot[..32]);
            // slot is exactly CATALOG_SCHEMA_SLOT_LEN=36 bytes; [32..36] is 4 bytes.
            let stored_crc = u32::from_le_bytes(
                slot[32..36]
                    .try_into()
                    .map_err(|_| HeliumError::Format("catalog schema-slot read failed".into()))?,
            );
            let actual_crc = crc32c::crc32c(&hash_bytes);
            if actual_crc != stored_crc {
                return Err(HeliumError::Format(format!(
                    "catalog schema-slot CRC mismatch: stored {stored_crc:#x}, computed {actual_crc:#x}"
                )));
            }
            let hash = blake3::Hash::from_bytes(hash_bytes);
            (Ok(resolver(&hash)?), None)
        } else {
            // Self-contained mode: schema_len (u32 LE) + zstd-compressed schema.
            let mut len_buf = [0u8; 4];
            inner.read_exact(&mut len_buf)?;
            let schema_len = u32::from_le_bytes(len_buf) as usize;
            let mut schema_bytes = vec![0u8; schema_len];
            inner.read_exact(&mut schema_bytes)?;
            let schema = zstd::decode_all(&schema_bytes[..])
                .map_err(|e| HeliumError::Format(format!("zstd decompress schema: {e}")))
                .and_then(|json| Schema::from_json(&json));
            (schema, Some(crc32c::crc32c(&schema_bytes)))
        };
        let body_start = inner.stream_position()?;

        let file_len = inner.seek(SeekFrom::End(0))?;
        // The trailer is 20 bytes: footer_len(8) + footer_crc32c(4) + magic(8).
        let trailer_len: u64 = 20;
        if file_len < body_start + trailer_len {
            return Err(HeliumError::Format("file truncated: no footer".into()));
        }
        inner.seek(SeekFrom::End(-(trailer_len as i64)))?;
        let mut fl_buf = [0u8; 8];
        inner.read_exact(&mut fl_buf)?;
        let footer_len = u64::from_le_bytes(fl_buf);

        let mut crc_buf = [0u8; 4];
        inner.read_exact(&mut crc_buf)?;
        let stored_crc = u32::from_le_bytes(crc_buf);

        let mut end_magic = [0u8; 8];
        inner.read_exact(&mut end_magic)?;
        if end_magic != header {
            return Err(HeliumError::Format(format!(
                "bad end magic: {end_magic:02x?}"
            )));
        }
        if footer_len > file_len - trailer_len - body_start {
            return Err(HeliumError::Format(format!(
                "footer length {footer_len} overruns body"
            )));
        }
        inner.seek(SeekFrom::Start(file_len - trailer_len - footer_len))?;
        let mut footer_bytes = vec![0u8; footer_len as usize];
        inner.read_exact(&mut footer_bytes)?;
        // CRC is over the on-disk (zstd-compressed) bytes, so corruption is
        // caught before decompression.
        let actual = crc32c::crc32c(&footer_bytes);
        if actual != stored_crc {
            return Err(HeliumError::Corrupted {
                coder: "<footer>".into(),
                reason: format!(
                    "footer CRC32C mismatch: expected {stored_crc:#x}, got {actual:#x}"
                ),
            });
        }
        // zstd-decompress the footer before parsing JSON.
        let footer_json: Vec<u8> = zstd::decode_all(&footer_bytes[..])
            .map_err(|e| HeliumError::Format(format!("zstd decompress footer: {e}")))?;
        let footer: Footer = serde_json::from_slice(&footer_json)?;

        if let (Some(stored), Some(actual)) = (footer.schema_crc32c, schema_crc32c)
            && stored != actual
        {
            return Err(HeliumError::Corrupted {
                coder: "<schema>".into(),
                reason: format!("schema CRC32C mismatch: stored {stored:#x}, computed {actual:#x}"),
            });
        }
        let schema = schema?;
        let pipelines = schema.resolve_all(registry)?;

        if footer.stripes.is_empty() {
            return Err(HeliumError::Format("footer has no stripes".into()));
        }
        for (s_idx, stripe) in footer.stripes.iter().enumerate() {
            if stripe.columns.len() != schema.columns.len() {
                return Err(HeliumError::Format(format!(
                    "stripe {s_idx} has {} column entries but schema has {}",
                    stripe.columns.len(),
                    schema.columns.len()
                )));
            }
            for (c_idx, (spec, loc)) in schema.columns.iter().zip(stripe.columns.iter()).enumerate()
            {
                let expected = spec.logical_type.physical_fields().len();
                if loc.physical.len() != expected {
                    return Err(HeliumError::Format(format!(
                        "stripe {s_idx} column {c_idx} ('{}') has {} physical entries, expected {expected}",
                        spec.name,
                        loc.physical.len()
                    )));
                }
            }
        }

        let mut group_pipelines = Vec::with_capacity(footer.stripes.len());
        for (s_idx, stripe) in footer.stripes.iter().enumerate() {
            let mut used = HashSet::new();
            let mut pipelines = Vec::with_capacity(stripe.groups.len());
            for group in &stripe.groups {
                let valid = flags & FLAG_COLUMN_GROUPS != 0
                    && group.distinct <= stripe.row_count
                    && group.columns.iter().all(|&column| {
                        used.insert(column)
                            && schema
                                .columns
                                .get(column)
                                .is_some_and(|spec| can_group(&spec.logical_type))
                    });
                if !valid {
                    return Err(HeliumError::Format(format!(
                        "stripe {s_idx} has a column group that is not valid"
                    )));
                }
                let pipeline = build_single_pipeline(
                    DataType::U32,
                    &group.encoding,
                    "<column group>",
                    registry,
                )?;
                pipelines.push(pipeline);
            }
            group_pipelines.push(pipelines);
        }

        Ok(Self {
            inner,
            row_numbers: HashMap::new(),
            meta: Arc::new(MetadataInner {
                schema,
                pipelines,
                body_start,
                file_len,
                footer_len,
                stripes: footer.stripes,
                group_pipelines,
                version,
                external_schema,
            }),
        })
    }

    /// The parsed header and footer, for sharing with other readers of the
    /// same file via [`from_metadata`](HeliumReader::from_metadata).
    pub fn metadata(&self) -> FileMetadata {
        FileMetadata(Arc::clone(&self.meta))
    }

    /// Open another reader over a file whose metadata is already parsed.
    ///
    /// `inner` must be the file `metadata` came from. No header or footer bytes
    /// are read; only the length is checked, so a file that was replaced by one
    /// of a different size is rejected here. Changed column data of the same
    /// size is caught by the per-column CRC32C when it is read.
    ///
    /// # Errors
    ///
    /// Returns [`HeliumError::Format`] if the length of `inner` differs from
    /// the length recorded in `metadata`.
    pub fn from_metadata(mut inner: R, metadata: FileMetadata) -> Result<Self> {
        let len = inner.seek(SeekFrom::End(0))?;
        let expected = metadata.0.file_len;
        if len != expected {
            return Err(HeliumError::Format(format!(
                "file changed since its metadata was read: expected {expected} bytes, found {len}"
            )));
        }
        Ok(Self {
            inner,
            row_numbers: HashMap::new(),
            meta: metadata.0,
        })
    }

    /// Returns the schema embedded in this file.
    pub fn schema(&self) -> &Schema {
        &self.meta.schema
    }

    /// Total row count across all stripes.
    pub fn row_count(&self) -> u64 {
        self.meta.stripes.iter().map(|s| s.row_count).sum()
    }

    /// Number of stripes in this file.
    pub fn stripe_count(&self) -> usize {
        self.meta.stripes.len()
    }

    /// Row count for a specific stripe (0-indexed).
    ///
    /// Returns `None` if `stripe_idx` is out of range.
    pub fn stripe_row_count(&self, stripe_idx: usize) -> Option<u64> {
        self.meta.stripes.get(stripe_idx).map(|s| s.row_count)
    }

    /// Per-stripe row counts, in order.
    pub fn stripe_row_counts(&self) -> Vec<u64> {
        self.meta.stripes.iter().map(|s| s.row_count).collect()
    }

    /// Per-stripe per-physical-column statistics for a logical column.
    ///
    /// Returns one [`PhysicalColumnStats`] per **physical** leaf of the
    /// logical column, in the same order as
    /// `Schema::column().logical_type.physical_fields()`. Returns `None`
    /// if `stripe_idx` is out of range or `column_name` is not in the
    /// schema.
    ///
    /// All fields inside a [`PhysicalColumnStats`] are `None` for files
    /// written without stats.
    pub fn stripe_column_stats(
        &self,
        stripe_idx: usize,
        column_name: &str,
    ) -> Option<Vec<PhysicalColumnStats>> {
        let col_idx = self.meta.schema.column_index(column_name)?;
        let stripe = self.meta.stripes.get(stripe_idx)?;
        let locs = &stripe.columns[col_idx].physical;
        Some(
            locs.iter()
                .map(|loc| PhysicalColumnStats {
                    min: loc.min.clone(),
                    max: loc.max.clone(),
                    null_count: loc.null_count,
                    has_non_finite: loc.has_non_finite,
                })
                .collect(),
        )
    }

    /// The equality filters of a logical column in one stripe.
    ///
    /// Returns one `Option<ContainmentFilter>` per **physical** leaf of the
    /// logical column, in the same order as
    /// `Schema::column().logical_type.physical_fields()`. `None` means the leaf
    /// has no filter, so any value might be present.
    ///
    /// Sets of distinct values come from the footer; Bloom filters are read from
    /// the file.
    ///
    /// # Errors
    ///
    /// Returns an error if the column or stripe does not exist, or if a Bloom
    /// filter cannot be read or fails its CRC32C check.
    pub fn stripe_column_filter(
        &mut self,
        stripe_idx: usize,
        column_name: &str,
    ) -> Result<Vec<Option<ContainmentFilter>>> {
        let col_idx = self.locate(column_name, stripe_idx)?;
        let leaves = self.meta.stripes[stripe_idx].columns[col_idx]
            .physical
            .len();
        (0..leaves)
            .map(|leaf| self.leaf_filter(stripe_idx, col_idx, leaf))
            .collect()
    }

    /// The filters of one physical leaf across all stripes.
    #[cfg(feature = "datafusion")]
    pub(crate) fn leaf_filters(
        &mut self,
        column_name: &str,
        leaf: usize,
    ) -> Result<Vec<Option<ContainmentFilter>>> {
        let col_idx = self.locate(column_name, 0)?;
        (0..self.meta.stripes.len())
            .map(|stripe_idx| self.leaf_filter(stripe_idx, col_idx, leaf))
            .collect()
    }

    fn leaf_filter(
        &mut self,
        stripe_idx: usize,
        col_idx: usize,
        leaf: usize,
    ) -> Result<Option<ContainmentFilter>> {
        let meta = &self.meta;
        let loc = &meta.stripes[stripe_idx].columns[col_idx].physical[leaf];
        match &loc.bloom {
            Some(bloom) => bloom.read(&mut self.inner, meta.body_start).map(Some),
            None => Ok(loc.filter.clone()),
        }
    }

    /// The index of a column, after checking that `stripe_idx` exists too.
    fn locate(&self, column_name: &str, stripe_idx: usize) -> Result<usize> {
        let col_idx =
            self.meta
                .schema
                .column_index(column_name)
                .ok_or_else(|| HeliumError::Schema {
                    column: column_name.into(),
                    reason: "column not in schema".into(),
                })?;
        if stripe_idx >= self.meta.stripes.len() {
            return Err(HeliumError::Format(format!(
                "stripe index {stripe_idx} out of range (have {})",
                self.meta.stripes.len()
            )));
        }
        Ok(col_idx)
    }

    /// Bytes of Bloom filters stored outside the footer.
    pub fn bloom_filter_bytes(&self) -> u64 {
        self.meta
            .stripes
            .iter()
            .flat_map(|s| &s.columns)
            .flat_map(|c| &c.physical)
            .filter_map(|p| p.bloom.as_ref())
            .map(|b| b.length)
            .sum()
    }

    /// Bytes saved because equal physical columns are stored once.
    ///
    /// [`column_byte_sizes`](HeliumReader::column_byte_sizes) and
    /// [`group_bytes`](HeliumReader::group_bytes) count such bytes every time they are
    /// used, so their sum exceeds the stored bytes by this much.
    pub fn shared_bytes(&self) -> u64 {
        let mut seen = HashSet::new();
        self.meta
            .stripes
            .iter()
            .flat_map(|s| {
                let leaves = s.columns.iter().flat_map(|c| &c.physical);
                let groups = s.groups.iter().map(|g| (g.offset, g.length));
                leaves.map(|p| (p.offset, p.length)).chain(groups)
            })
            .filter(|&(offset, length)| length > 0 && !seen.insert(offset))
            .map(|(_, length)| length)
            .sum()
    }

    /// Bytes of the row numbers of column groups, which belong to no single column.
    /// Zero if the file has no groups. See [`Schema::with_column_groups`].
    pub fn group_bytes(&self) -> u64 {
        let groups = self.meta.stripes.iter().flat_map(|s| &s.groups);
        groups.map(|g| g.length).sum()
    }

    /// The column groups of a stripe: the names of their columns, and how many distinct
    /// rows they have. Empty if `stripe_idx` is out of range.
    pub fn stripe_column_groups(&self, stripe_idx: usize) -> Vec<(Vec<&str>, u64)> {
        let name = |&column: &usize| self.meta.schema.columns[column].name.as_str();
        let groups = self.meta.stripes.get(stripe_idx).map(|s| &s.groups);
        groups
            .into_iter()
            .flatten()
            .map(|g| (g.columns.iter().map(name).collect(), g.distinct))
            .collect()
    }

    /// Iterator over all logical column names in schema order.
    pub fn column_names(&self) -> impl Iterator<Item = &str> {
        self.meta.schema.columns.iter().map(|c| c.name.as_str())
    }

    /// Per-stripe per-logical-column on-disk byte size summary.
    ///
    /// Returns a vector of `(column_name, total_encoded_bytes_across_stripes)`
    /// in schema column order. The byte count is the sum of all physical-leaf
    /// encoded sizes for that logical column, across every stripe. This is the
    /// **on-disk** encoded size, not the in-memory decoded size. Bytes that several
    /// columns share (see [`shared_bytes`](HeliumReader::shared_bytes)) count for each.
    ///
    /// Useful for `helium stats` and any other tool that needs to understand
    /// the storage breakdown of a `.he` file without reading the column data.
    pub fn column_byte_sizes(&self) -> Vec<(String, u64)> {
        self.meta
            .schema
            .columns
            .iter()
            .enumerate()
            .map(|(col_idx, spec)| {
                let total: u64 = self
                    .meta
                    .stripes
                    .iter()
                    .map(|stripe| {
                        stripe.columns[col_idx]
                            .physical
                            .iter()
                            .map(|loc| loc.length)
                            .sum::<u64>()
                    })
                    .sum();
                (spec.name.clone(), total)
            })
            .collect()
    }

    /// Approximate on-disk region sizes: `(header_bytes, body_bytes, footer_bytes)`.
    ///
    /// - `header_bytes` = byte offset where the body starts (everything before
    ///   the first stripe: magic + schema slot).
    /// - `body_bytes` = total file size minus header and footer regions. This
    ///   includes [`bloom_filter_bytes`](HeliumReader::bloom_filter_bytes).
    /// - `footer_bytes` = on-disk footer payload length plus the 20-byte
    ///   trailer (footer_len field + CRC32C field + end magic).
    ///
    /// These numbers are derived from metadata cached at open time — no extra
    /// I/O is required.
    pub fn region_sizes(&self) -> (u64, u64, u64) {
        // The trailer is 20 bytes: footer_len(8) + footer_crc32c(4) + magic(8).
        let trailer_len: u64 = 20;
        let footer_region = self.meta.footer_len + trailer_len;
        let body_bytes = self
            .meta
            .file_len
            .saturating_sub(self.meta.body_start + footer_region);
        (self.meta.body_start, body_bytes, footer_region)
    }

    /// Return a human-readable format descriptor for display (e.g. `helium
    /// stats`): the generation plus the storage mode, such as
    /// `"v1"` (self-contained) or `"v1 (catalog)"`.
    pub fn version_str(&self) -> String {
        if self.meta.external_schema {
            format!("v{} (catalog)", self.meta.version)
        } else {
            format!("v{}", self.meta.version)
        }
    }

    /// Read a logical column at a specific stripe (0-indexed).
    pub fn read_column_at_stripe(
        &mut self,
        name: &str,
        stripe_idx: usize,
    ) -> Result<LogicalColumn> {
        let idx = self.locate(name, stripe_idx)?;
        self.read_column_piece(idx, stripe_idx)
    }

    /// Read a logical column across *all* stripes, concatenating results.
    ///
    /// Each stripe of a `Dictionary` column has its own dictionary. They are
    /// merged into one, and the indices refer to the merged dictionary.
    pub fn read_column(&mut self, name: &str) -> Result<LogicalColumn> {
        let idx = self
            .meta
            .schema
            .column_index(name)
            .ok_or_else(|| HeliumError::Schema {
                column: name.into(),
                reason: "column not in schema".into(),
            })?;
        let stripe_count = self.meta.stripes.len();
        if stripe_count == 1 {
            return self.read_column_piece(idx, 0);
        }

        let logical_type = self.meta.schema.columns[idx].logical_type.clone();
        let mut pieces = Vec::with_capacity(stripe_count);
        for s_idx in 0..stripe_count {
            pieces.push(self.read_column_piece(idx, s_idx)?);
        }
        concat_logical_columns(pieces, &logical_type).map_err(|e| match e {
            HeliumError::Schema { reason, .. } => HeliumError::Schema {
                column: name.into(),
                reason,
            },
            other => other,
        })
    }

    /// Project a subset of columns into a new `.he` file (a column "slice").
    ///
    /// Writes `columns` (in the given order) to `dst` as a fresh self-contained
    /// file whose schema is [`Schema::project`]ed to exactly those columns,
    /// preserving each column's encodings and the source's stripe boundaries.
    /// Returns the `dst` sink (like [`HeliumWriter::finish`]).
    ///
    /// **Zero-copy**: the already-encoded leaf bytes are copied verbatim — no
    /// coder runs, and each leaf's stored CRC32C, min/max, null-count and
    /// filters are reused from the source file (they cannot change when the
    /// bytes don't). Only the byte offsets are recomputed.
    /// The columns of a group stay in it, also when only some of them are kept.
    /// Every leaf's CRC is re-checked against the source footer during the copy,
    /// so corruption surfaces here rather than being propagated. Works for every
    /// logical type, including `Dictionary` columns in multi-stripe files.
    ///
    /// `registry` is used only to validate that the projected schema resolves
    /// (every kept column's pipeline is buildable); no encoding is performed.
    ///
    /// Errors if `columns` is empty, or any name is absent / requested twice.
    ///
    /// [`Schema::project`]: crate::Schema::project
    pub fn project_to<W: Write + Seek>(
        &mut self,
        columns: &[&str],
        mut dst: W,
        registry: &CoderRegistry,
    ) -> Result<W> {
        if columns.is_empty() {
            return Err(HeliumError::Schema {
                column: "<projection>".into(),
                reason: "projection must select at least one column".into(),
            });
        }
        let subset = self.meta.schema.project(columns)?;
        // Validate the projected schema resolves with this registry (no encode).
        resolve_and_validate_pipelines(&subset, registry)?;

        // Source column indices for the kept columns, in output order.
        let mut col_indices = Vec::with_capacity(columns.len());
        for &name in columns {
            let idx = self
                .meta
                .schema
                .column_index(name)
                .ok_or_else(|| HeliumError::Schema {
                    column: name.into(),
                    reason: "column not in schema".into(),
                })?;
            col_indices.push(idx);
        }

        // Snapshot the leaf metadata we need (offsets/length/crc/stats), which
        // releases the borrow on `self` so we can read from `self.inner` below.
        let body_start = self.meta.body_start;
        let plan: Vec<(u64, Vec<LogicalLocation>, Vec<GroupLocation>)> = self
            .meta
            .stripes
            .iter()
            .map(|s| {
                let cols: Vec<LogicalLocation> = col_indices
                    .iter()
                    .map(|&ci| s.columns[ci].clone())
                    .collect();
                let groups = s.groups.iter().filter_map(|group| {
                    let mut group = group.clone();
                    let kept = |old| col_indices.iter().position(|&ci| ci == old);
                    group.columns = group.columns.into_iter().filter_map(kept).collect();
                    (!group.columns.is_empty()).then_some(group)
                });
                (s.row_count, cols, groups.collect())
            })
            .collect();

        // --- Write the self-contained header ---
        let grouped = plan.iter().any(|(_, _, groups)| !groups.is_empty());
        let header = file_header(if grouped { FLAG_COLUMN_GROUPS } else { 0 });
        dst.write_all(&header)?;
        let schema_crc32c = write_schema(&mut dst, &subset)?;
        let new_body_start = dst.stream_position()?;

        // --- Copy leaf bytes verbatim, recomputing offsets, reusing metadata ---
        let mut buf: Vec<u8> = Vec::new();
        let mut stored = StoredLeaves::default();
        let mut new_stripes = Vec::with_capacity(plan.len());
        for (row_count, src_cols, mut groups) in plan {
            let mut new_columns = Vec::with_capacity(src_cols.len());
            for loc in &src_cols {
                let mut new_physical = Vec::with_capacity(loc.physical.len());
                for p in &loc.physical {
                    self.inner.seek(SeekFrom::Start(body_start + p.offset))?;
                    buf.resize(p.length as usize, 0);
                    self.inner.read_exact(&mut buf)?;
                    let actual = crc32c::crc32c(&buf);
                    if actual != p.crc32c {
                        return Err(HeliumError::Corrupted {
                            coder: "<slice>".into(),
                            reason: format!(
                                "source leaf CRC32C mismatch during slice: stored {:#x}, got {actual:#x}",
                                p.crc32c
                            ),
                        });
                    }
                    let new_offset =
                        stored.write(&mut dst, new_body_start, &buf, blake3::hash(&buf))?;
                    let filter = match &p.bloom {
                        Some(bloom) => Some(bloom.read(&mut self.inner, body_start)?),
                        None => p.filter.clone(),
                    };
                    new_physical.push(PhysicalLocation {
                        offset: new_offset,
                        length: p.length,
                        crc32c: p.crc32c,
                        min: p.min.clone(),
                        max: p.max.clone(),
                        null_count: p.null_count,
                        has_non_finite: p.has_non_finite,
                        filter,
                        bloom: None,
                    });
                }
                new_columns.push(LogicalLocation {
                    physical: new_physical,
                });
            }
            for group in &mut groups {
                let bytes = group.read_bytes(&mut self.inner, body_start)?;
                group.offset =
                    stored.write(&mut dst, new_body_start, &bytes, blake3::hash(&bytes))?;
            }
            new_stripes.push(StripeIndex {
                row_count,
                columns: new_columns,
                groups,
            });
        }

        write_tail(
            &mut dst,
            new_body_start,
            new_stripes,
            Some(schema_crc32c),
            &header,
        )?;
        Ok(dst)
    }

    /// Read all columns across all stripes into a `name → LogicalColumn` map.
    ///
    /// Equivalent to calling [`read_column`] for every column name. Returns an
    /// error if any column fails to decode.
    ///
    /// [`read_column`]: HeliumReader::read_column
    pub fn read_all(&mut self) -> Result<HashMap<String, LogicalColumn>> {
        let names: Vec<String> = self
            .meta
            .schema
            .columns
            .iter()
            .map(|c| c.name.clone())
            .collect();
        let mut out = HashMap::with_capacity(names.len());
        for name in names {
            let data = self.read_column(&name)?;
            out.insert(name, data);
        }
        Ok(out)
    }

    /// Read one stripe as an Arrow `RecordBatch`.
    ///
    /// Convenience for callers that want to pipe Helium data through
    /// Arrow-native consumers (DataFusion, polars, Arrow Flight, etc.).
    ///
    /// Uses [`HeliumReader::read_column_at_stripe`] per column under the hood,
    /// then converts each [`LogicalColumn`] to an Arrow array using
    /// [`crate::arrow::to_arrow_array`], and wraps the result in a
    /// `RecordBatch` with the schema returned by
    /// [`crate::arrow::schema_to_arrow`].
    ///
    /// # Dict columns
    ///
    /// Dict columns are safe to use here because this method reads one stripe
    /// at a time — each stripe's dictionary is self-contained.
    ///
    /// # Errors
    ///
    /// Returns an error if `stripe_idx` is out of range, if any column fails
    /// to decode, or if any [`LogicalColumn`] → Arrow conversion fails.
    #[cfg(feature = "arrow")]
    pub fn read_record_batch(
        &mut self,
        stripe_idx: usize,
    ) -> Result<arrow::record_batch::RecordBatch> {
        use crate::arrow::{schema_to_arrow, to_arrow_array};

        if stripe_idx >= self.meta.stripes.len() {
            return Err(HeliumError::Format(format!(
                "stripe index {stripe_idx} out of range (have {})",
                self.meta.stripes.len()
            )));
        }

        let arrow_schema = Arc::new(schema_to_arrow(&self.meta.schema));
        let col_count = self.meta.schema.columns.len();
        let mut arrays = Vec::with_capacity(col_count);

        for i in 0..col_count {
            let spec = &self.meta.schema.columns[i];
            let name = spec.name.clone();
            let lt = spec.logical_type.clone();
            let col = self.read_column_piece(i, stripe_idx)?;
            let arr = to_arrow_array(&col, &lt).map_err(|e| HeliumError::Schema {
                column: name.clone(),
                reason: format!("Arrow conversion failed: {e}"),
            })?;
            arrays.push(arr);
        }

        arrow::record_batch::RecordBatch::try_new(arrow_schema, arrays)
            .map_err(|e| HeliumError::Format(format!("RecordBatch::try_new: {e}")))
    }

    fn read_column_piece(&mut self, col_idx: usize, stripe_idx: usize) -> Result<LogicalColumn> {
        let spec = &self.meta.schema.columns[col_idx];
        let pipes = &self.meta.pipelines[col_idx];
        let stripe = &self.meta.stripes[stripe_idx];
        let locs = &stripe.columns[col_idx].physical;
        let group = stripe
            .groups
            .iter()
            .position(|group| group.columns.contains(&col_idx));
        // A group stores only its distinct rows.
        let row_count = match group {
            Some(group) => stripe.groups[group].distinct as usize,
            None => stripe.row_count as usize,
        };
        let column_name = spec.name.clone();

        // Leaf-path names (dotted) for richer error context on CRC / decode
        // failures inside a deeply-nested type: failures must pinpoint the
        // failing leaf.
        let physical_field_names = spec.logical_type.physical_fields();

        let mut physical_parts = Vec::with_capacity(locs.len());
        for ((loc, pipe), field) in locs
            .iter()
            .zip(pipes.iter())
            .zip(physical_field_names.iter())
        {
            self.inner
                .seek(SeekFrom::Start(self.meta.body_start + loc.offset))?;
            let mut bytes = vec![0u8; loc.length as usize];
            self.inner
                .read_exact(&mut bytes)
                .map_err(|e| HeliumError::Schema {
                    column: column_name.clone(),
                    reason: format!(
                        "reading physical column bytes for leaf '{}': {e}",
                        field.role
                    ),
                })?;
            // Files always carry a per-leaf CRC32C.
            let actual = crc32c::crc32c(&bytes);
            if actual != loc.crc32c {
                return Err(HeliumError::Corrupted {
                    coder: column_name.clone(),
                    reason: format!(
                        "stripe {stripe_idx} leaf '{}' CRC32C mismatch: \
                         stored {:#x}, computed {actual:#x}",
                        field.role, loc.crc32c
                    ),
                });
            }
            let decoded =
                pipe.decode(ColumnData::Bytes(bytes))
                    .map_err(|e| HeliumError::Schema {
                        column: column_name.clone(),
                        reason: format!("leaf '{}': {e}", field.role),
                    })?;
            physical_parts.push(decoded);
        }

        let column = LogicalColumn::compose(physical_parts, &spec.logical_type, row_count)
            .map_err(|e| match e {
                HeliumError::Schema { reason, .. } => HeliumError::Schema {
                    column: column_name.clone(),
                    reason,
                },
                other => other,
            })?;
        match group {
            Some(group) => take_rows(&column, &self.row_numbers(stripe_idx, group)?),
            None => Ok(column),
        }
    }

    /// The row numbers of a column group.
    fn row_numbers(&mut self, stripe_idx: usize, group_idx: usize) -> Result<Arc<Vec<u32>>> {
        let stripe = &self.meta.stripes[stripe_idx];
        let group = &stripe.groups[group_idx];
        let rows = stripe.row_count as usize;
        let key = (group.offset, group.length);
        if let Some(ids) = self.row_numbers.get(&key).filter(|ids| ids.len() == rows) {
            return Ok(Arc::clone(ids));
        }
        let bytes = group.read_bytes(&mut self.inner, self.meta.body_start)?;
        let pipeline = &self.meta.group_pipelines[stripe_idx][group_idx];
        let ids = match pipeline.decode(ColumnData::Bytes(bytes))? {
            ColumnData::U32(ids) if ids.len() == rows => Arc::new(ids),
            _ => {
                return Err(corrupted_group(format!(
                    "stripe {stripe_idx} does not have {rows} row numbers"
                )));
            }
        };
        let kept: usize = self.row_numbers.values().map(|ids| ids.len()).sum();
        if kept + rows > MAX_ROW_NUMBERS {
            self.row_numbers.clear();
        }
        self.row_numbers.insert(key, Arc::clone(&ids));
        Ok(ids)
    }
}

// ---------------------------------------------------------------------------
// Cross-stripe concatenation
// ---------------------------------------------------------------------------

fn concat_logical_columns(pieces: Vec<LogicalColumn>, lt: &LogicalType) -> Result<LogicalColumn> {
    use LogicalColumn as LC;
    match lt {
        LogicalType::Primitive { .. } => {
            let mut out: Option<ColumnData> = None;
            for p in pieces {
                let LC::Primitive(d) = p else {
                    return Err(schema_err("concat: expected Primitive pieces"));
                };
                out = Some(match out {
                    None => d,
                    Some(acc) => concat_column_data(acc, d)?,
                });
            }
            out.map(LC::Primitive)
                .ok_or_else(|| schema_err("concat: no pieces provided for Primitive"))
        }
        LogicalType::Utf8 => {
            let mut all: Vec<String> = Vec::new();
            for p in pieces {
                let LC::Utf8(v) = p else {
                    return Err(schema_err("concat: expected Utf8 pieces"));
                };
                all.extend(v);
            }
            Ok(LC::Utf8(all))
        }
        LogicalType::Binary => {
            let mut all: Vec<Vec<u8>> = Vec::new();
            for p in pieces {
                let LC::Binary(v) = p else {
                    return Err(schema_err("concat: expected Binary pieces"));
                };
                all.extend(v);
            }
            Ok(LC::Binary(all))
        }
        LogicalType::Dictionary { inner } => {
            // Put the stripes' dictionaries one after another and shift each
            // stripe's indices to match.
            let mut dictionaries = Vec::with_capacity(pieces.len());
            let mut indices: Vec<u32> = Vec::new();
            let mut base: u32 = 0;
            for piece in pieces {
                let LC::Dictionary {
                    dictionary,
                    indices: piece_indices,
                } = piece
                else {
                    return Err(schema_err("concat: expected Dictionary pieces"));
                };
                let next = u32::try_from(dictionary.row_count())
                    .ok()
                    .and_then(|len| base.checked_add(len))
                    .ok_or_else(|| schema_err("concat: merged dictionary exceeds u32 indices"))?;
                indices.extend(piece_indices.iter().map(|i| base + i));
                dictionaries.push(*dictionary);
                base = next;
            }
            let all = concat_logical_columns(dictionaries, inner)?;

            // Values that several stripes share are now repeated. Encoding the
            // joined dictionary finds them, for the types that support it.
            let encoded = match all {
                LC::Utf8(values) => LC::dict_encode_utf8(values),
                LC::Primitive(values) if values.data_type() != DataType::Bytes => {
                    LC::dict_encode_primitive(values)?
                }
                other => {
                    return Ok(LC::Dictionary {
                        dictionary: Box::new(other),
                        indices,
                    });
                }
            };
            let LC::Dictionary {
                dictionary,
                indices: merged,
            } = encoded
            else {
                return Err(schema_err("concat: expected a Dictionary encoding"));
            };
            for i in &mut indices {
                *i = merged[*i as usize];
            }
            Ok(LC::Dictionary {
                dictionary,
                indices,
            })
        }
        LogicalType::List { inner } => {
            // Concat outer offsets (rebasing each stripe), then concat inner values.
            let mut acc_offsets: Vec<u32> = vec![0];
            let mut value_pieces: Vec<LogicalColumn> = Vec::new();
            for piece in pieces {
                let LC::List { offsets, values } = piece else {
                    return Err(schema_err("concat: expected List pieces"));
                };
                // acc_offsets always has at least one element (initialized with vec![0]).
                let Some(&base) = acc_offsets.last() else {
                    return Err(schema_err("concat: acc_offsets unexpectedly empty"));
                };
                for &o in &offsets[1..] {
                    acc_offsets.push(base + o);
                }
                value_pieces.push(*values);
            }
            let concatenated_values = concat_logical_columns(value_pieces, inner)?;
            Ok(LC::List {
                offsets: acc_offsets,
                values: Box::new(concatenated_values),
            })
        }
        LogicalType::Union {
            variants: spec_variants,
        } => {
            // Concat tags; concat each variant's compacted data independently.
            let n = spec_variants.len();
            let mut acc_tags: Vec<u8> = Vec::new();
            let mut var_pieces: Vec<Vec<LogicalColumn>> = (0..n).map(|_| Vec::new()).collect();
            for piece in pieces {
                let LC::Union { tags, variants } = piece else {
                    return Err(schema_err("concat: expected Union pieces"));
                };
                acc_tags.extend(tags);
                for (i, (_, v_col)) in variants.into_iter().enumerate() {
                    var_pieces[i].push(v_col);
                }
            }
            let mut result_variants = Vec::with_capacity(n);
            for ((v_name, v_lt), pieces) in spec_variants.iter().zip(var_pieces) {
                let concat = concat_logical_columns(pieces, v_lt)?;
                result_variants.push((v_name.clone(), concat));
            }
            Ok(LC::Union {
                tags: acc_tags,
                variants: result_variants,
            })
        }
        LogicalType::Nullable { inner } => {
            // Concat present bitmaps; concat compacted inner values independently.
            let mut acc_present: Vec<bool> = Vec::new();
            let mut value_pieces: Vec<LogicalColumn> = Vec::new();
            for piece in pieces {
                let LC::Nullable { present, value } = piece else {
                    return Err(schema_err("concat: expected Nullable pieces"));
                };
                acc_present.extend(present);
                value_pieces.push(*value);
            }
            let concat_value = concat_logical_columns(value_pieces, inner)?;
            Ok(LC::Nullable {
                present: acc_present,
                value: Box::new(concat_value),
            })
        }
        LogicalType::Map { key, value } => {
            // Concat offsets (rebasing), then concat keys and values independently.
            let mut acc_offsets: Vec<u32> = vec![0];
            let mut key_pieces: Vec<LogicalColumn> = Vec::new();
            let mut value_pieces: Vec<LogicalColumn> = Vec::new();
            for piece in pieces {
                let LC::Map {
                    offsets,
                    keys,
                    values,
                } = piece
                else {
                    return Err(schema_err("concat: expected Map pieces"));
                };
                // acc_offsets always has at least one element (initialized with vec![0]).
                let Some(&base) = acc_offsets.last() else {
                    return Err(schema_err("concat: acc_offsets unexpectedly empty"));
                };
                for &o in &offsets[1..] {
                    acc_offsets.push(base + o);
                }
                key_pieces.push(*keys);
                value_pieces.push(*values);
            }
            let concat_keys = concat_logical_columns(key_pieces, key)?;
            let concat_values = concat_logical_columns(value_pieces, value)?;
            Ok(LC::Map {
                offsets: acc_offsets,
                keys: Box::new(concat_keys),
                values: Box::new(concat_values),
            })
        }
        LogicalType::Struct {
            fields: spec_fields,
        } => {
            // Collect pieces per field, then concatenate each field independently.
            let n_fields = spec_fields.len();
            let mut per_field: Vec<Vec<LogicalColumn>> =
                (0..n_fields).map(|_| Vec::new()).collect();
            for piece in pieces {
                let LC::Struct {
                    fields: piece_fields,
                } = piece
                else {
                    return Err(schema_err("concat: expected Struct pieces"));
                };
                if piece_fields.len() != n_fields {
                    return Err(schema_err(
                        "concat: Struct field count mismatch across stripes",
                    ));
                }
                for (i, (_, field_col)) in piece_fields.into_iter().enumerate() {
                    per_field[i].push(field_col);
                }
            }
            let mut result_fields = Vec::with_capacity(n_fields);
            for (spec_field, field_pieces) in spec_fields.iter().zip(per_field) {
                let concatenated = concat_logical_columns(field_pieces, &spec_field.logical_type)?;
                result_fields.push((spec_field.name.clone(), concatenated));
            }
            Ok(LC::Struct {
                fields: result_fields,
            })
        }

        // Semantic types: simple Vec concatenation.
        LogicalType::Bool => {
            let mut all: Vec<bool> = Vec::new();
            for p in pieces {
                let LC::Bool(values) = p else {
                    return Err(schema_err("concat: expected Bool pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Bool(all))
        }
        LogicalType::Decimal128 { .. } => {
            let mut all: Vec<i128> = Vec::new();
            for p in pieces {
                let LC::Decimal128 { values } = p else {
                    return Err(schema_err("concat: expected Decimal128 pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Decimal128 { values: all })
        }
        LogicalType::Date {
            unit: crate::core::schema::DateUnit::Days,
        } => {
            let mut all: Vec<i32> = Vec::new();
            for p in pieces {
                let LC::Date32 { values } = p else {
                    return Err(schema_err("concat: expected Date32 pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Date32 { values: all })
        }
        LogicalType::Date {
            unit: crate::core::schema::DateUnit::Millis,
        } => {
            let mut all: Vec<i64> = Vec::new();
            for p in pieces {
                let LC::Date64 { values } = p else {
                    return Err(schema_err("concat: expected Date64 pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Date64 { values: all })
        }
        LogicalType::Datetime { .. } => {
            let mut all: Vec<i64> = Vec::new();
            for p in pieces {
                let LC::Datetime { values } = p else {
                    return Err(schema_err("concat: expected Datetime pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Datetime { values: all })
        }
        LogicalType::Time { .. } => {
            let mut all: Vec<i64> = Vec::new();
            for p in pieces {
                let LC::Time { values } = p else {
                    return Err(schema_err("concat: expected Time pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Time { values: all })
        }
        LogicalType::Duration { .. } => {
            let mut all: Vec<i64> = Vec::new();
            for p in pieces {
                let LC::Duration { values } = p else {
                    return Err(schema_err("concat: expected Duration pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Duration { values: all })
        }
        LogicalType::Decimal256 { .. } => {
            let mut all = Vec::new();
            for p in pieces {
                let LC::Decimal256 { values } = p else {
                    return Err(schema_err("concat: expected Decimal256 pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Decimal256 { values: all })
        }
        LogicalType::Uuid => {
            let mut all = Vec::new();
            for p in pieces {
                let LC::Uuid(values) = p else {
                    return Err(schema_err("concat: expected Uuid pieces"));
                };
                all.extend(values);
            }
            Ok(LC::Uuid(all))
        }
    }
}

fn schema_err(msg: &str) -> HeliumError {
    HeliumError::Schema {
        column: "<concat>".into(),
        reason: msg.into(),
    }
}

fn concat_column_data(a: ColumnData, b: ColumnData) -> Result<ColumnData> {
    if a.data_type() != b.data_type() {
        return Err(schema_err(&format!(
            "concat: type mismatch {:?} vs {:?}",
            a.data_type(),
            b.data_type()
        )));
    }
    Ok(match (a, b) {
        (ColumnData::I8(mut x), ColumnData::I8(y)) => {
            x.extend(y);
            ColumnData::I8(x)
        }
        (ColumnData::I16(mut x), ColumnData::I16(y)) => {
            x.extend(y);
            ColumnData::I16(x)
        }
        (ColumnData::I32(mut x), ColumnData::I32(y)) => {
            x.extend(y);
            ColumnData::I32(x)
        }
        (ColumnData::I64(mut x), ColumnData::I64(y)) => {
            x.extend(y);
            ColumnData::I64(x)
        }
        (ColumnData::U8(mut x), ColumnData::U8(y)) => {
            x.extend(y);
            ColumnData::U8(x)
        }
        (ColumnData::U16(mut x), ColumnData::U16(y)) => {
            x.extend(y);
            ColumnData::U16(x)
        }
        (ColumnData::U32(mut x), ColumnData::U32(y)) => {
            x.extend(y);
            ColumnData::U32(x)
        }
        (ColumnData::U64(mut x), ColumnData::U64(y)) => {
            x.extend(y);
            ColumnData::U64(x)
        }
        (ColumnData::F16(mut x), ColumnData::F16(y)) => {
            x.extend(y);
            ColumnData::F16(x)
        }
        (ColumnData::F32(mut x), ColumnData::F32(y)) => {
            x.extend(y);
            ColumnData::F32(x)
        }
        (ColumnData::F64(mut x), ColumnData::F64(y)) => {
            x.extend(y);
            ColumnData::F64(x)
        }
        (ColumnData::Bytes(mut x), ColumnData::Bytes(y)) => {
            x.extend(y);
            ColumnData::Bytes(x)
        }
        _ => unreachable!("types compared above"),
    })
}
