//! Encoding picker.
//!
//! Automatically selects optimal compression pipelines per column by measuring
//! compressed size on sample data.  The main entry point is [`crate::optimizer::Optimizer`], which
//! accepts (name, [`LogicalType`], [`LogicalColumn`]) triples and returns a
//! [`Schema`] with best-fit encodings filled in.
//!
//! # Quick start
//!
//! ```rust
//! use helium::{ColumnData, LogicalColumn, LogicalType, DataType};
//! use helium::optimizer::Optimizer;
//!
//! // Build sample data
//! let values: Vec<i64> = (0..1000).map(|i| i * 1000).collect();
//! let lc = LogicalColumn::Primitive(ColumnData::I64(values));
//! let lt = LogicalType::Primitive { data_type: DataType::I64 };
//!
//! // Optimize
//! let schema = Optimizer::new()
//!     .optimize(vec![("timestamp".to_string(), lt, lc)])
//!     .unwrap();
//! assert_eq!(schema.columns.len(), 1);
//! ```
//!
//! # Extended API
//!
//! - [`crate::optimizer::measure_encoding`] — measure the compressed byte count of a given
//!   `ColumnSpec` + `LogicalColumn` pair.
//! - [`crate::optimizer::candidates::LeafCandidate`] — a candidate pipeline for a single physical leaf.
//! - [`crate::optimizer::candidates::structural_candidates`] / [`crate::optimizer::candidates::data_candidates`] — generate
//!   heuristic candidate sets for structural and data leaves.
//! - [`crate::optimizer::picker::measure_pipeline`] — measure one leaf pipeline.
//! - [`crate::optimizer::picker::pick_best_leaf`] — pick best encoding for one physical leaf.

pub mod candidates;
mod groups;
pub mod picker;
pub mod recursive;

use std::cmp::Reverse;

use crate::core::parallel;
use crate::{
    CoderRegistry, CoderSpec, ColumnSpec, HeliumError, LogicalColumn, LogicalType, Result, Schema,
};

/// How many encodings of a column are measured on all files.
const MAX_CANDIDATES: usize = 8;

// ---------------------------------------------------------------------------
// Schema-shape reconciliation
// ---------------------------------------------------------------------------

/// Reshape a source [`LogicalColumn`] so its physical shape matches `target`.
///
/// The optimizer may promote low-cardinality `Utf8` and `Primitive` data
/// columns to `Dictionary<T>` (see [`Optimizer`]). When that happens, callers
/// holding the *plain* column must dict-encode it before writing or measuring it
/// against the optimized schema. This helper performs that reconciliation,
/// recursing through containers (`Nullable`, `List`, `Struct`, `Map` value,
/// `Union`) so promotions on inner data columns are also reflected.
///
/// For any `(target, column)` pair that already matches — or that the optimizer
/// could not have promoted — the column is returned unchanged.
pub fn reshape_to_schema_type(lc: LogicalColumn, target: &LogicalType) -> Result<LogicalColumn> {
    Ok(match (target, lc) {
        // Plain → Dictionary promotions the optimizer can perform.
        (LogicalType::Dictionary { inner }, LogicalColumn::Utf8(strings))
            if matches!(inner.as_ref(), LogicalType::Utf8) =>
        {
            LogicalColumn::dict_encode_utf8(strings)
        }
        (LogicalType::Dictionary { inner }, LogicalColumn::Primitive(cd))
            if matches!(inner.as_ref(), LogicalType::Primitive { .. }) =>
        {
            LogicalColumn::dict_encode_primitive(cd)?
        }
        // Recurse through containers.
        (LogicalType::Nullable { inner }, LogicalColumn::Nullable { present, value }) => {
            LogicalColumn::Nullable {
                present,
                value: Box::new(reshape_to_schema_type(*value, inner)?),
            }
        }
        (LogicalType::List { inner }, LogicalColumn::List { offsets, values }) => {
            LogicalColumn::List {
                offsets,
                values: Box::new(reshape_to_schema_type(*values, inner)?),
            }
        }
        (LogicalType::Struct { fields: tfields }, LogicalColumn::Struct { fields: cfields }) => {
            let mut new_fields = Vec::with_capacity(cfields.len());
            for ((name, col), fs) in cfields.into_iter().zip(tfields.iter()) {
                new_fields.push((name, reshape_to_schema_type(col, &fs.logical_type)?));
            }
            LogicalColumn::Struct { fields: new_fields }
        }
        (
            LogicalType::Map { value, .. },
            LogicalColumn::Map {
                offsets,
                keys,
                values,
            },
        ) => LogicalColumn::Map {
            offsets,
            keys,
            // Map keys are never promoted; only reshape the value side.
            values: Box::new(reshape_to_schema_type(*values, value)?),
        },
        (LogicalType::Union { variants: tv }, LogicalColumn::Union { tags, variants: cv }) => {
            let mut new_variants = Vec::with_capacity(cv.len());
            for ((name, col), (_, vt)) in cv.into_iter().zip(tv.iter()) {
                new_variants.push((name, reshape_to_schema_type(col, vt)?));
            }
            LogicalColumn::Union {
                tags,
                variants: new_variants,
            }
        }
        // No promotion applicable — return unchanged.
        (_, other) => other,
    })
}

pub use candidates::{LeafCandidate, data_candidates, structural_candidates};
pub use picker::{measure_pipeline, pick_best_leaf};

// ---------------------------------------------------------------------------
// Public measurement primitive (promoted from examples/compare_codecs.rs)
// ---------------------------------------------------------------------------

/// Measure the total compressed byte count when encoding `lc` using the
/// pipeline declared in `spec`.
///
/// This is the promoted form of `encode_one_column` from
/// `examples/compare_codecs.rs`.  It builds physical pipelines from the
/// `ColumnSpec`, decomposes `lc` into physical leaf columns, runs each through
/// its pipeline, and sums the output byte counts.
///
/// Returns an error if any pipeline stage fails (type mismatch, unknown coder,
/// invalid encoding, etc.).
pub fn measure_encoding(
    spec: &ColumnSpec,
    lc: LogicalColumn,
    registry: &CoderRegistry,
) -> Result<usize> {
    let schema = Schema::new(vec![spec.clone()]);
    let all_pipelines = schema.resolve_all(registry)?;
    let pipes = &all_pipelines[0];
    let parts = lc.decompose(&spec.logical_type)?;
    let mut total = 0usize;
    for (part, pipe) in parts.into_iter().zip(pipes.iter()) {
        let encoded = pipe.encode(part)?;
        if let crate::ColumnData::Bytes(b) = encoded {
            total += b.len();
        }
    }
    Ok(total)
}

// ---------------------------------------------------------------------------
// Optimizer
// ---------------------------------------------------------------------------

/// Configuration for the optimizer.
///
/// Controls which terminal block compressor (`zstd`, `lz4`, `snappy`) is placed
/// at the end of every pipeline.  Other structural coders (delta, gorilla,
/// leb128, rle, bitpack_auto, pcodec, etc.) are selected per-leaf by the
/// heuristic candidate generator in [`candidates`].
#[derive(Debug, Clone)]
pub struct OptimizerConfig {
    /// Terminal block compressor (`"zstd"`, `"lz4"`, or `"snappy"`).
    /// Default: `"zstd"`.
    pub terminal: String,
    /// Global zstd compression level, applied to every `zstd` terminal the
    /// optimizer emits. The level is a single global setting — it is **not**
    /// searched per column. `None` leaves the terminal parameter-free, which
    /// the coder reads as the zstd default (3). Ignored when `terminal` is not
    /// `"zstd"`.
    pub zstd_level: Option<i32>,
}

impl Default for OptimizerConfig {
    fn default() -> Self {
        Self {
            terminal: "zstd".into(),
            zstd_level: None,
        }
    }
}

/// Encoding picker that automatically selects compression pipelines.
///
/// The optimizer measures compressed size on sample data and picks the
/// pipeline that produces the fewest bytes for each physical leaf column.
/// It handles all `LogicalType` variants including recursive types
/// (Struct, List, Map, Nullable, Union).
///
/// # Usage pattern
///
/// 1. Build sample data as `LogicalColumn` values (typically a representative
///    stripe of ≥1 000 rows for reliable compression measurements).
/// 2. Call [`Optimizer::optimize`] with `(name, LogicalType, LogicalColumn)` triples.
/// 3. Use the returned `Schema` to construct a `HeliumWriter`.
///
/// # Automatic dictionary promotion
///
/// For low-cardinality **data** leaves — `Utf8` and `Primitive` columns — the
/// optimizer automatically considers a `Dictionary<T>` representation, mirroring
/// what Parquet/ORC do.
/// The decision is measurement-based: a cheap distinct-count gate
/// (`distinct ≤ min(rows/2, 65_536)`) decides whether dict has any chance, and
/// only then does the optimizer encode both the plain and dict variants and
/// keep whichever is smaller (plain on a tie). Averages are the typical number
/// that gains from a dictionary: they repeat, but have too many digits for pcodec.
/// See `recursive::optimize_type`.
///
/// You can still build a `LogicalColumn::Dictionary` explicitly (via
/// `LogicalColumn::dict_encode_primitive` / `dict_encode_utf8`); the optimizer
/// will optimize its leaves as before.
pub struct Optimizer {
    registry: CoderRegistry,
    config: OptimizerConfig,
    threads: usize,
}

impl Default for Optimizer {
    fn default() -> Self {
        Self::new()
    }
}

impl Optimizer {
    /// Create a new optimizer with default settings (zstd terminal).
    pub fn new() -> Self {
        Self::with_config(OptimizerConfig::default())
    }

    /// Create a new optimizer with a custom terminal compressor.
    ///
    /// `terminal` must be one of `"zstd"`, `"lz4"`, `"snappy"`.
    pub fn with_terminal(terminal: impl Into<String>) -> Self {
        Self::with_config(OptimizerConfig {
            terminal: terminal.into(),
            ..OptimizerConfig::default()
        })
    }

    /// Create a new optimizer with a custom configuration.
    pub fn with_config(config: OptimizerConfig) -> Self {
        Self {
            registry: CoderRegistry::default(),
            config,
            threads: parallel::default_threads(),
        }
    }

    /// Set the global zstd compression level (1–22; the zstd default is 3).
    ///
    /// The level is applied to every `zstd` terminal the optimizer emits; it is
    /// a single global knob, not searched per column. No effect unless the
    /// terminal compressor is `zstd`.
    pub fn with_zstd_level(mut self, level: i32) -> Self {
        self.config.zstd_level = Some(level);
        self
    }

    /// Limit the threads that [`Optimizer::optimize`] uses. The default is one per CPU.
    pub fn with_threads(mut self, threads: usize) -> Self {
        self.threads = threads.max(1);
        self
    }

    /// Return the current terminal coder ID.
    pub fn terminal(&self) -> &str {
        &self.config.terminal
    }

    /// Build the fully-specified terminal coder spec (id + global level).
    fn terminal_spec(&self) -> CoderSpec {
        let spec = CoderSpec::new(&self.config.terminal);
        match self.config.zstd_level {
            Some(level) if self.config.terminal == "zstd" => spec.with_param("level", level),
            _ => spec,
        }
    }

    /// Optimize encodings for a list of columns.
    ///
    /// Each entry is `(column_name, logical_type_skeleton, sample_data)`.
    /// The skeleton specifies the structural type (which physical leaves exist and
    /// their data types); the optimizer fills in the encoding pipelines.
    ///
    /// Returns a [`Schema`] ready for use with [`crate::HeliumWriter`]. It can be stored
    /// as JSON and used for all data of the same kind.
    ///
    /// Columns that repeat together become [`Schema::column_groups`] if that makes the
    /// sample at least 0.5 % smaller.
    ///
    /// Works on several columns at the same time; see [`Optimizer::with_threads`].
    pub fn optimize(&self, columns: Vec<(String, LogicalType, LogicalColumn)>) -> Result<Schema> {
        self.optimize_files(vec![columns])
    }

    /// Optimize encodings for several files that will be stored one by one with the same
    /// schema.
    ///
    /// `files` has rows of each of them, with the same names and types. That is better
    /// than one sample with the rows of all files: a dictionary that pays off once can
    /// be too large for every single file.
    pub fn optimize_files(
        &self,
        files: Vec<Vec<(String, LogicalType, LogicalColumn)>>,
    ) -> Result<Schema> {
        let terminal = self.terminal_spec();
        let skeleton = |file: &Vec<(String, LogicalType, _)>| -> Vec<(String, LogicalType)> {
            file.iter()
                .map(|(n, lt, _)| (n.clone(), lt.clone()))
                .collect()
        };
        let columns = files.first().map(skeleton).unwrap_or_default();
        if files.iter().any(|file| skeleton(file) != columns) {
            return Err(HeliumError::Schema {
                column: "<optimizer>".into(),
                reason: "the files must have the same columns with the same types".into(),
            });
        }
        // The data by column, and the best encodings for every file.
        let mut data: Vec<Vec<LogicalColumn>> = vec![Vec::new(); columns.len()];
        for file in files {
            for (data, (_, _, column)) in data.iter_mut().zip(file) {
                data.push(column);
            }
        }
        let jobs = columns.iter().zip(&data).enumerate();
        let jobs = jobs.flat_map(|(i, (column, data))| data.iter().map(move |d| (i, column, d)));
        let best = parallel::map(jobs.collect(), self.threads, |(i, (name, lt), data)| {
            let (lt, data) = (lt.clone(), data.clone());
            let spec = recursive::optimize_column(name, lt, data, &terminal, &self.registry)?;
            Ok((i, spec))
        });
        let best = best
            .into_iter()
            .collect::<Result<Vec<(usize, ColumnSpec)>>>()?;
        let mut candidates = vec![Vec::new(); columns.len()];
        for (i, spec) in best {
            candidates[i].push(spec);
        }

        let jobs = candidates.into_iter().zip(&data).collect();
        let specs = parallel::map(jobs, self.threads, |(candidates, data)| {
            self.best_for_all(candidates, data)
        });
        let schema = Schema::new(specs.into_iter().collect::<Result<_>>()?);
        let mut files: Vec<Vec<LogicalColumn>> = Vec::new();
        for (column, spec) in data.into_iter().zip(&schema.columns) {
            files.resize_with(column.len(), Vec::new);
            for (file, column) in files.iter_mut().zip(column) {
                file.push(reshape_to_schema_type(column, &spec.logical_type)?);
            }
        }
        let groups = groups::choose(&schema, files, &self.registry, self.threads)?;
        Ok(schema.with_column_groups(groups))
    }

    /// The one of `candidates` that makes a column smallest in all files together.
    fn best_for_all(
        &self,
        candidates: Vec<ColumnSpec>,
        data: &[LogicalColumn],
    ) -> Result<ColumnSpec> {
        let mut distinct: Vec<(usize, ColumnSpec)> = Vec::new();
        for spec in candidates {
            match distinct.iter_mut().find(|(_, s)| *s == spec) {
                Some((files, _)) => *files += 1,
                None => distinct.push((1, spec)),
            }
        }
        // What suits hardly any file is not worth measuring.
        distinct.sort_by_key(|&(files, _)| Reverse(files));
        distinct.truncate(MAX_CANDIDATES);
        let mut best: Option<(usize, ColumnSpec)> = None;
        let measure = distinct.len() > 1;
        for (_, spec) in distinct {
            let sizes = data.iter().filter(|_| measure).map(|column| {
                let column = reshape_to_schema_type(column.clone(), &spec.logical_type)?;
                measure_encoding(&spec, column, &self.registry)
            });
            let size = sizes.sum::<Result<usize>>()?;
            if best.as_ref().is_none_or(|(least, _)| size < *least) {
                best = Some((size, spec));
            }
        }
        best.map(|(_, spec)| spec)
            .ok_or_else(|| HeliumError::Schema {
                column: "<optimizer>".into(),
                reason: "no data to measure".into(),
            })
    }
}
