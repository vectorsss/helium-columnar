//! `helium convert` — bidirectional conversion between `.he` and external formats.
//!
//! # Supported formats
//!
//! | Name | Extensions | Read | Write |
//! |---|---|---|---|
//! | `csv` | `.csv` | Yes | Yes |
//! | `json` | `.json`, `.ndjson` | Yes | Yes |
//! | `parquet` | `.parquet` | Yes | Yes |
//! | `avro` | `.avro` | Yes | Yes |
//! | `avsc` | `.avsc` | Yes (schema-only) | No |
//! | `ber` | `.ber`, `.der` | Yes, with `--asn1` | No |
//! | `he` | `.he` | Yes | Yes |
//!
//! # Direction inference
//!
//! Direction is determined by the `--from` / `--to` flag pair, or inferred from
//! file extensions when the flags are omitted.
//!
//! - `from == he, to != he` → export (`.he` → external format)
//! - `from != he, to == he` → import (external format → `.he`)
//! - Both `he` → error
//! - Neither `he` → error

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use helium::catalog::Catalog;
use helium::schema::asn1::BerDecoder;
use helium::{CoderRegistry, HeliumReader, HeliumWriter, LogicalColumn, LogicalType, Schema};

// ---------------------------------------------------------------------------
// Format enum
// ---------------------------------------------------------------------------

/// A recognised format name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fmt {
    Csv,
    Json,
    Parquet,
    /// Avro schema (`.avsc`). Import only; export produces a clear error.
    AvroSchema,
    /// Avro Object Container Format (`.avro`). Both import and export supported.
    Avro,
    /// Records in BER or DER. Import only, with the ASN.1 modules that describe them.
    Ber,
    He,
}

impl Fmt {
    /// Parse a user-supplied format string (case-insensitive).
    fn from_str(s: &str) -> anyhow::Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "csv" => Ok(Self::Csv),
            "json" | "ndjson" => Ok(Self::Json),
            "parquet" => Ok(Self::Parquet),
            "avsc" => Ok(Self::AvroSchema),
            "avro" => Ok(Self::Avro),
            "ber" | "der" => Ok(Self::Ber),
            "he" | "helium" => Ok(Self::He),
            other => bail!(
                "convert: unknown format '{other}'; \
                 supported formats are: csv, json, parquet, avsc, avro, ber, he"
            ),
        }
    }

    /// Infer format from a file extension.
    fn from_path(path: &Path) -> anyhow::Result<Self> {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        match ext.as_str() {
            "csv" => Ok(Self::Csv),
            "json" | "ndjson" => Ok(Self::Json),
            "parquet" => Ok(Self::Parquet),
            "avsc" => Ok(Self::AvroSchema),
            "avro" => Ok(Self::Avro),
            "ber" | "der" => Ok(Self::Ber),
            "he" => Ok(Self::He),
            other => bail!(
                "convert: cannot infer format from extension '.{other}'; \
                 use --from or --to to specify the format. \
                 Supported formats: csv, json, parquet, avsc, avro, ber, he"
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

/// Options for the `convert` subcommand.
///
/// Bundled to keep [`run`]'s argument count within clippy's limit.
#[derive(Clone, Copy)]
pub struct ConvertOptions<'a> {
    pub input: &'a Path,
    pub schema_path: Option<&'a Path>,
    /// Fail if the input does not fit the schema of `schema_path`, instead of changing
    /// the types in it.
    pub strict_schema: bool,
    /// Measure encodings on a sample instead of using the defaults (import only).
    pub optimize: bool,
    pub output: &'a Path,
    pub from_flag: Option<&'a str>,
    pub to_flag: Option<&'a str>,
    pub catalog_dir: Option<&'a Path>,
    /// CSV-only: error on List/Map/Union types instead of JSON-stringifying them.
    pub csv_strict: bool,
    /// Split the output into stripes of at most this many rows (0 = single stripe).
    pub stripe_rows: Option<usize>,
    /// Columns to write Bloom filters for (import only).
    pub bloom: &'a [String],
    /// Groups of columns that repeat together, instead of those of the schema (import
    /// only).
    pub groups: &'a [Vec<String>],
    /// CSV field delimiter byte. Default: `b','`. Ignored for non-CSV inputs.
    pub delimiter: u8,
    /// Texts that mean null instead of the usual ones (CSV import only).
    pub null_values: &'a [String],
    /// ASN.1 modules, as files and directories (BER import only).
    pub asn1: &'a [PathBuf],
    /// The ASN.1 type of the records (BER import only).
    pub type_name: Option<&'a str>,
    /// Leave out values that the modules do not define (BER import only).
    pub skip_unknown: bool,
    /// ASN.1 types of times and numbers to keep as bytes (BER import only).
    pub raw: &'a [String],
    /// Write a file for every kind of record (BER import only).
    pub split: bool,
}

/// Run the `convert` subcommand.
///
/// Resolves direction from `--from` / `--to` flags or file extensions, then
/// dispatches to the appropriate import or export path.
///
/// When `opts.catalog_dir` is `Some`:
/// - If converting external → `.he`, uses [`Catalog::open_writer`] to emit a
///   catalog-mode file and register the schema as a side-effect.
/// - If converting `.he` → external, uses [`HeliumReader::new_with_resolver`]
///   so catalog-mode inputs are readable.
/// - If neither side is `.he`, prints a warning and continues without using the
///   catalog.
///
/// `opts.csv_strict` applies only when `to == Csv`. When `true`, List/Map/Union
/// columns produce an error instead of being JSON-stringified. Struct columns
/// always flatten to dotted sub-columns regardless of this flag.
pub fn run(opts: ConvertOptions<'_>) -> anyhow::Result<()> {
    let ConvertOptions {
        input,
        schema_path,
        strict_schema,
        optimize,
        output,
        from_flag,
        to_flag,
        catalog_dir,
        csv_strict,
        stripe_rows,
        bloom,
        groups,
        delimiter,
        null_values,
        asn1,
        type_name,
        skip_unknown,
        raw,
        split,
    } = opts;

    // Resolve from / to formats.
    let from = if let Some(f) = from_flag {
        Fmt::from_str(f)?
    } else {
        Fmt::from_path(input)?
    };

    let to = if let Some(t) = to_flag {
        Fmt::from_str(t)?
    } else {
        Fmt::from_path(output)?
    };

    let ber_options =
        !asn1.is_empty() || type_name.is_some() || skip_unknown || !raw.is_empty() || split;
    if from != Fmt::Ber && ber_options {
        bail!(
            "--asn1, --type, --skip-unknown, --raw and --split are only for BER inputs (--from ber)"
        );
    }

    // Validate direction.
    match (from, to) {
        (Fmt::He, Fmt::He) => bail!("convert: both --from and --to resolve to .he; nothing to do"),
        (f, t) if f != Fmt::He && t != Fmt::He => {
            // Neither side is .he — warn about --catalog if provided.
            if catalog_dir.is_some() {
                eprintln!("warning: --catalog has no effect when neither side is .he");
            }
            bail!(
                "convert: neither --from nor --to is .he; specify direction \
                 explicitly with --to he or --from he, or use a different tool for \
                 format-to-format conversion (it would be lossy through Helium's \
                 logical-type model)"
            )
        }
        (Fmt::He, to_fmt) => {
            // Export: .he → external format.
            if schema_path.is_some() {
                eprintln!(
                    "warning: --schema is ignored when exporting from .he \
                     (schema is embedded in the .he file)"
                );
            }
            if strict_schema {
                eprintln!("warning: --strict-schema has no effect when exporting from .he");
            }
            if optimize {
                eprintln!("warning: --optimize has no effect when exporting from .he");
            }
            if stripe_rows.is_some() {
                eprintln!("warning: --stripe-rows has no effect when exporting from .he");
            }
            if !bloom.is_empty() {
                eprintln!("warning: --bloom has no effect when exporting from .he");
            }
            if !groups.is_empty() {
                eprintln!("warning: --group has no effect when exporting from .he");
            }
            if !null_values.is_empty() {
                eprintln!("warning: --null-value has no effect when exporting from .he");
            }
            export_he(input, to_fmt, output, catalog_dir, csv_strict, delimiter)
        }
        (from_fmt, Fmt::He) => {
            // Import: external format → .he.
            import_to_he(opts, from_fmt)
        }
        _ => unreachable!(),
    }
}

// ---------------------------------------------------------------------------
// Import path (external → .he)
// ---------------------------------------------------------------------------

fn import_to_he(opts: ConvertOptions<'_>, from_fmt: Fmt) -> anyhow::Result<()> {
    let ConvertOptions {
        input,
        schema_path,
        strict_schema,
        optimize,
        output,
        catalog_dir,
        stripe_rows,
        bloom,
        groups,
        delimiter,
        null_values,
        ..
    } = opts;

    // Validate that the input format can be imported.
    if from_fmt == Fmt::He {
        bail!("convert: --from he with --to he is not meaningful");
    }

    // Map Fmt → the loader's Format.
    let loader_fmt = match from_fmt {
        Fmt::Csv => super::loader::Format::Csv,
        Fmt::Json => super::loader::Format::Json,
        Fmt::Parquet => super::loader::Format::Parquet,
        Fmt::AvroSchema => super::loader::Format::AvroSchema,
        Fmt::Avro => super::loader::Format::Avro,
        Fmt::Ber => super::loader::Format::Ber,
        Fmt::He => unreachable!(),
    };

    let decoder = match from_fmt {
        Fmt::Ber => Some(ber_decoder(&opts)?),
        _ => None,
    };
    super::loader::check_null_values(null_values, loader_fmt)?;
    if let (true, Some(decoder)) = (opts.split, &decoder) {
        return super::split::run(&opts, decoder);
    }

    // Resolve schema.
    let mut given = schema_path.map(load_schema_file).transpose()?;
    // What is given with the command is used instead of what the schema says.
    let null_values = match &mut given {
        Some(schema) if null_values.is_empty() => schema.null_values.clone(),
        Some(schema) => {
            schema.null_values = null_values.to_vec();
            null_values.to_vec()
        }
        None => null_values.to_vec(),
    };
    let load_opts = super::loader::LoadOptions {
        delimiter,
        null_values: &null_values,
        ber: decoder.as_ref(),
    };
    let schema = if let Some(schema) = given {
        schema
    } else if optimize {
        let rows = optimize_sample_rows(stripe_rows);
        super::optimize_schema::optimize(&[input], loader_fmt, &load_opts, rows, None)?
    } else {
        super::loader::infer_schema_for_fmt(input, loader_fmt, &load_opts)?
    };

    // Checked before the output file is created, so that a misspelled name does
    // not replace an existing file.
    if let Some(name) = bloom.iter().find(|n| schema.column_index(n).is_none()) {
        bail!("convert: --bloom column '{name}' is not in the schema");
    }
    let schema = match groups {
        [] => schema,
        groups => schema.with_column_groups(groups.to_vec()),
    };
    schema.validate().context("--group")?;

    let import = |schema: &Schema| {
        let mut left_out = Vec::new();
        write_output(output, |out| {
            let mut writer = open_writer(out, schema, catalog_dir, bloom)?;
            left_out = import_rows(
                &mut writer,
                input,
                loader_fmt,
                schema,
                stripe_rows,
                &load_opts,
            )
            .with_context(|| format!("loading data from '{}'", input.display()))?;
            if strict_schema && !left_out.is_empty() {
                bail!(
                    "'{}' has columns that the schema does not have: {}",
                    input.display(),
                    left_out.join(", ")
                );
            }
            writer.finish().context("finalising .he file")?;
            Ok(())
        })?;
        Ok(left_out)
    };
    // The types of BER records come from their ASN.1 modules, not from a sample.
    let can_widen = schema_path.is_some() && !strict_schema && from_fmt != Fmt::Ber;
    let widen = || super::widen::widen(input, loader_fmt, &load_opts, &schema);
    let left_out = if can_widen && !Output::new(output).replaceable() {
        // What is written to a pipe cannot be taken back.
        import(&widen()?.unwrap_or(schema.clone()))?
    } else {
        match import(&schema) {
            Err(e) if can_widen => match widen()? {
                Some(wider) => import(&wider)?,
                None => return Err(e),
            },
            result => result?,
        }
    };
    if !left_out.is_empty() {
        eprintln!(
            "warning: left out, because the schema does not have them: {}",
            left_out.join(", ")
        );
    }
    print_written(output, None);
    Ok(())
}

/// Write all rows of `input`. Returns the columns that `schema` does not have.
fn import_rows(
    writer: &mut HeliumWriter<File>,
    input: &Path,
    fmt: super::loader::Format,
    schema: &Schema,
    stripe_rows: Option<usize>,
    opts: &super::loader::LoadOptions<'_>,
) -> anyhow::Result<Vec<String>> {
    // One stripe of all rows by default. Otherwise, peak memory is
    // O(chunk_rows × column_count).
    let chunk_rows = stripe_rows.filter(|&n| n > 0).unwrap_or(usize::MAX);
    let mut first_chunk = true;
    let mut write = |chunk| {
        if !first_chunk {
            writer.finish_stripe().context("finishing stripe")?;
        }
        first_chunk = false;
        write_columns(writer, chunk)
    };
    super::loader::load_data_chunked(input, fmt, schema, chunk_rows, opts, &mut write)
}

fn ber_decoder(opts: &ConvertOptions<'_>) -> anyhow::Result<BerDecoder> {
    if opts.asn1.is_empty() {
        bail!(super::loader::BER_NEEDS_MODULES);
    }
    let (mut modules, type_name) = super::asn1::load(opts.asn1, opts.type_name)?;
    for name in opts.raw {
        modules.keep_bytes(name).context("--raw")?;
    }
    Ok(modules
        .ber_decoder(&type_name)?
        .skip_unknown(opts.skip_unknown))
}

/// Rows on which `--optimize` measures encodings: about one stripe, because a
/// dictionary that pays off in a large stripe can cost space in a small one.
/// Fewer than 10,000 rows say too little about the data.
pub fn optimize_sample_rows(stripe_rows: Option<usize>) -> usize {
    let most = super::optimize_schema::SAMPLE_ROWS;
    match stripe_rows {
        None | Some(0) => most,
        Some(rows) => rows.clamp(10_000, most),
    }
}

/// Let `write` create the output, and put it in its place when it is complete. After a
/// failure, `output` is as it was.
fn write_output(
    output: &Path,
    write: impl FnOnce(&Output) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let output = Output::new(output);
    write(&output)?;
    output.commit()
}

/// A file that is written under a temporary name next to its own, and moved there by
/// [`Output::commit`]. Without that, the temporary file is deleted.
pub struct Output {
    /// The name that the user gave.
    path: PathBuf,
    target: PathBuf,
    temporary: Option<PathBuf>,
}

impl Output {
    pub fn new(path: &Path) -> Self {
        // Write through a symbolic link, not over it.
        let target = path.canonicalize().unwrap_or_else(|_| path.to_owned());
        // Pipes and devices cannot be replaced.
        let replaceable = std::fs::metadata(&target).map_or(true, |m| m.is_file());
        let temporary = target.file_name().filter(|_| replaceable).map(|name| {
            let name = name.to_string_lossy();
            target.with_file_name(format!(".{name}.{}.tmp", std::process::id()))
        });
        Self {
            path: path.to_owned(),
            target,
            temporary,
        }
    }

    /// Whether a failure leaves what was there before.
    fn replaceable(&self) -> bool {
        self.temporary.is_some()
    }

    /// Where to write.
    fn path(&self) -> &Path {
        self.temporary.as_ref().unwrap_or(&self.target)
    }

    fn create(&self) -> anyhow::Result<File> {
        File::create(self.path())
            .with_context(|| format!("creating output file '{}'", self.path.display()))
    }

    pub fn commit(mut self) -> anyhow::Result<()> {
        let Some(temporary) = &self.temporary else {
            return Ok(());
        };
        if let Ok(existing) = std::fs::metadata(&self.target) {
            std::fs::set_permissions(temporary, existing.permissions())?;
        }
        std::fs::rename(temporary, &self.target)
            .with_context(|| format!("creating output file '{}'", self.path.display()))?;
        self.temporary = None;
        Ok(())
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if let Some(temporary) = &self.temporary {
            // The error that led here is the one to report.
            let _ = std::fs::remove_file(temporary);
        }
    }
}

pub fn print_written(path: &Path, rows: Option<usize>) {
    match rows {
        Some(rows) => eprintln!("wrote '{}' ({rows} rows)", path.display()),
        None => eprintln!("wrote '{}'", path.display()),
    }
}

/// A writer for `output`; with a catalog, the schema is registered there.
pub fn open_writer(
    output: &Output,
    schema: &Schema,
    catalog_dir: Option<&Path>,
    bloom: &[String],
) -> anyhow::Result<HeliumWriter<File>> {
    let registry = CoderRegistry::default();
    let file = output.create()?;
    let writer = if let Some(dir) = catalog_dir {
        Catalog::open(dir)
            .with_context(|| format!("opening catalog at '{}'", dir.display()))?
            .open_writer(file, schema.clone(), &registry)
            .context("initialising catalog-mode HeliumWriter")?
    } else {
        HeliumWriter::new(file, schema.clone(), &registry).context("initialising HeliumWriter")?
    };
    writer.with_bloom_filters(bloom).context("--bloom")
}

pub fn write_columns(
    writer: &mut HeliumWriter<File>,
    data: Vec<(String, LogicalType, LogicalColumn)>,
) -> anyhow::Result<()> {
    let (names, columns): (Vec<_>, Vec<_>) = data.into_iter().map(|(n, _, c)| (n, c)).unzip();
    let columns = names.iter().zip(columns);
    let columns = columns.map(|(name, column)| (name.as_str(), || Ok(column)));
    writer
        .write_columns(columns.collect())
        .context("writing columns")
}

// ---------------------------------------------------------------------------
// Export path (.he → external)
// ---------------------------------------------------------------------------

fn export_he(
    input: &Path,
    to_fmt: Fmt,
    output: &Path,
    catalog_dir: Option<&Path>,
    csv_strict: bool,
    delimiter: u8,
) -> anyhow::Result<()> {
    // Open the .he file.
    let file =
        File::open(input).with_context(|| format!("opening .he file '{}'", input.display()))?;
    let registry = CoderRegistry::default();
    let mut reader = if let Some(cat_dir) = catalog_dir {
        // Catalog mode: use resolver so catalog-mode inputs are readable.
        let catalog = Catalog::open(cat_dir)
            .with_context(|| format!("opening catalog at '{}'", cat_dir.display()))?;
        HeliumReader::new_with_resolver(file, &registry, catalog.resolver()).with_context(|| {
            format!(
                "reading .he file '{}' with catalog resolver",
                input.display()
            )
        })?
    } else {
        HeliumReader::new(file, &registry)
            .with_context(|| format!("reading .he file '{}'", input.display()))?
    };

    let schema = reader.schema().clone();
    let columns: HashMap<String, helium::LogicalColumn> = reader
        .read_all()
        .with_context(|| format!("reading columns from '{}'", input.display()))?;

    write_output(output, |out| {
        match to_fmt {
            Fmt::Csv => {
                let out_file = out.create()?;
                let opts = helium::schema::csv::CsvWriteOptions {
                    strict: csv_strict,
                    delimiter,
                };
                helium::schema::csv::write_csv_with_options(&schema, &columns, out_file, &opts)
                    .with_context(|| format!("writing CSV to '{}'", output.display()))?;
            }
            Fmt::Json => {
                let out_file = out.create()?;
                helium::schema::json::write_json(&schema, &columns, out_file)
                    .with_context(|| format!("writing JSON to '{}'", output.display()))?;
            }
            Fmt::Parquet => {
                let out_file = out.create()?;
                helium::schema::parquet::write_parquet(&schema, &columns, out_file)
                    .with_context(|| format!("writing Parquet to '{}'", output.display()))?;
            }
            Fmt::AvroSchema => {
                bail!(
                    "convert: --to avsc means schema only; use --to avro to export data \
                 (--to avsc writes only a schema JSON, not an Avro data container file)"
                );
            }
            Fmt::Avro => {
                helium::schema::write_avro_data(out.path(), &schema, &columns)
                    .with_context(|| format!("writing Avro to '{}'", output.display()))?;
            }
            Fmt::Ber => bail!("convert: writing BER is not supported"),
            Fmt::He => unreachable!(),
        }
        Ok(())
    })?;

    eprintln!("wrote '{}'", output.display());
    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Load a schema from a JSON file on disk.
fn load_schema_file(path: &Path) -> anyhow::Result<Schema> {
    let bytes =
        std::fs::read(path).with_context(|| format!("reading schema file '{}'", path.display()))?;
    Schema::from_json(&bytes)
        .with_context(|| format!("parsing schema JSON from '{}'", path.display()))
}
