//! `helium` — columnar compression toolkit binary.
//!
//! # Subcommands
//!
//! | Subcommand | Description |
//! |---|---|
//! | `convert` | Convert CSV / JSON / Parquet / Avro ↔ `.he`, and BER → `.he` |
//! | `infer-schema` | Emit a Tier-1 default schema for the given input file |
//! | `optimize-schema` | Emit a measured-optimal schema (runs optimizer) |
//! | `compare` | Compression-rate table across codec terminals |
//! | `slice` | Copy some columns of a `.he` file into a new one |
//! | `stats` | Sizes and value ranges of the columns of a `.he` file |
//! | `verify` | Read all columns from a `.he` file and verify integrity |
//! | `catalog list` | List all BLAKE3 hashes registered in a catalog directory |
//! | `catalog verify` | Verify catalog directory consistency |
//! | `sql` | Run a SQL query against one or more `.he` files (requires `datafusion` feature) |

// Safety-first: deny panicking unwrap/expect/panic in binary code too (the
// library is covered by the same deny in lib.rs). See lib.rs for rationale.
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use clap::{Parser, Subcommand};

mod cli;

// ---------------------------------------------------------------------------
// Delimiter helper
// ---------------------------------------------------------------------------

/// Parse a `--delimiter` string into a single ASCII byte.
///
/// Accepts any single ASCII character (e.g. `","`, `";"`, `"|"`).
/// Returns an error for empty strings, multi-character strings, or
/// non-ASCII characters.
fn parse_delimiter(s: &str) -> anyhow::Result<u8> {
    match s.as_bytes() {
        [b] if b.is_ascii() => Ok(*b),
        _ => anyhow::bail!("--delimiter must be a single ASCII character, got {s:?}"),
    }
}

// ---------------------------------------------------------------------------
// CLI definitions
// ---------------------------------------------------------------------------

/// Helium columnar-compression toolkit.
#[derive(Parser)]
#[command(
    name    = "helium",
    about   = "Helium columnar-compression toolkit",
    version,
    propagate_version = true,
    // No-args invocation prints help instead of clap's terse error.
    // Inherited by every subcommand below: `helium`, `helium convert`,
    // `helium catalog`, etc. all show their own help when called bare.
    arg_required_else_help = true,
    subcommand_required = true,
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert between `.he` and external formats (CSV / JSON / Parquet / Avro).
    ///
    /// Direction is inferred from the file extensions of `input` and `-o`.
    /// Use `--from` and `--to` to override extension-based detection.
    /// `--catalog DIR` opts into catalog-mode output, or supplies the
    /// resolver when reading a catalog-mode input. `--delimiter` sets the CSV
    /// field separator (e.g. `;` for European CSV).
    ///
    /// Supported format names: `csv`, `json`, `parquet`, `avro`, `avsc`, `ber`, `he`.
    /// `.avro` (Object Container) is read/write data; `.avsc` is an Avro
    /// schema only — it provides a schema for an external→`.he` import but
    /// carries no rows, so `--to avsc` is rejected (use `--to avro`).
    /// `.ber` and `.der` are records in the encodings BER and DER of ASN.1, such as
    /// the charging records of telecom networks. They can only be read, and need the
    /// ASN.1 modules that describe them.
    ///
    /// Examples:
    ///   helium convert data.csv -o data.he
    ///   helium convert data.he  -o out.csv
    ///   helium convert data.he  -o out.avro
    ///   helium convert data.txt -o data.he --from csv --to he
    ///   helium convert euro.csv -o euro.he --delimiter ';'
    ///   helium convert data.csv -o data.he --optimize
    ///   helium convert data.csv -o data.he --catalog /path/to/catalog
    ///   helium convert cdr.ber -o cdr.he --asn1 GPRSChargingDataTypes.asn --asn1 modules/
    #[command(arg_required_else_help = true)]
    Convert {
        /// Input file
        input: PathBuf,
        /// JSON schema file to use for encoding (inferred if omitted; only applies when converting TO .he)
        ///
        /// If a value does not fit its type in the schema, the column gets a type that
        /// all values fit, and a warning says so. Columns that the schema does not have
        /// are left out, also with a warning.
        #[arg(long, value_name = "SCHEMA.json")]
        schema: Option<PathBuf>,
        /// Treat the schema as a contract: fail if a value does not fit its type, or if
        /// the input has columns that the schema does not have. No output is written then.
        #[arg(long, requires = "schema")]
        strict_schema: bool,
        /// Choose the encodings by measuring them on the first rows of the input,
        /// for smaller files. Same as `optimize-schema` followed by `--schema`,
        /// but measures on one stripe (10,000 to 200,000 rows). To convert many
        /// files of the same kind, run `optimize-schema` once instead.
        /// Also finds columns that repeat together, as if given with `--group`, if that
        /// makes the sample at least 0.5 % smaller. Version 0.1.0 cannot read such files.
        /// Has no effect when exporting from .he.
        #[arg(long, conflicts_with = "schema")]
        optimize: bool,
        /// Output file path
        #[arg(short = 'o', long, value_name = "OUTPUT")]
        output: PathBuf,
        /// Override the source format (csv, json, parquet, avro, avsc, ber, he)
        #[arg(long, value_name = "FMT")]
        from: Option<String>,
        /// Override the destination format (csv, json, parquet, avro, he)
        #[arg(long, value_name = "FMT")]
        to: Option<String>,
        /// Catalog directory for catalog-mode output or resolving a catalog-mode input
        #[arg(long, value_name = "DIR")]
        catalog: Option<PathBuf>,
        /// CSV-only: error on List/Map/Union types instead of JSON-stringifying them.
        /// Struct types always flatten to dotted columns regardless of this flag.
        #[arg(long)]
        csv_strict: bool,
        /// Split the output into stripes of at most N rows each.
        /// Defaults to 0 (single stripe). Has no effect when exporting from .he.
        #[arg(long, value_name = "N")]
        stripe_rows: Option<usize>,
        /// Columns to write Bloom filters for, comma-separated. SQL queries of the
        /// form `WHERE col = x` then skip stripes without the value. Worth it for
        /// columns with many distinct values that are looked up by value, such as
        /// subscriber IDs; costs about 1.2 bytes per distinct value per stripe.
        /// Only useful together with --stripe-rows, and only when converting TO .he.
        #[arg(long, value_name = "COLUMNS", value_delimiter = ',')]
        bloom: Vec<String>,
        /// Columns that repeat together, comma-separated, such as
        /// `operator,frequency,cell_id`. Their distinct combinations are stored once,
        /// with a number per row, in the stripes where that is smaller. Can be given
        /// several times, for other columns. Replaces the groups that `--optimize`
        /// or `--schema` has. Reading one of the columns alone gets a
        /// little slower, and version 0.1.0 cannot read the file. Only for converting
        /// TO .he.
        #[arg(long, value_name = "COLUMNS")]
        group: Vec<String>,
        /// CSV field delimiter (single ASCII character). Default: ','.
        /// Use ';' for European-style CSV. Ignored for non-CSV inputs.
        #[arg(long, value_name = "CHAR", default_value = ",")]
        delimiter: String,
        /// A text in CSV inputs that means null, such as `-` or `-999`, so that a column
        /// of numbers stays one. Can be given several times. Replaces the default, which
        /// is NULL, null and NA, or the texts that `--schema` has. The empty text always
        /// means null. Nulls are exported as the empty text.
        #[arg(long, value_name = "TEXT", allow_hyphen_values = true)]
        null_value: Vec<String>,
        /// ASN.1 modules that describe a BER input: a file, or a directory of .asn /
        /// .asn1 files. Can be given several times; start with the module that defines
        /// the records.
        #[arg(long, value_name = "PATH")]
        asn1: Vec<PathBuf>,
        /// The ASN.1 type of the records in a BER input. A CHOICE, such as GPRSRecord,
        /// reads files with several kinds of records, into one column. Not needed if
        /// the first module has only one type that no other type uses.
        #[arg(long = "type", value_name = "NAME")]
        type_name: Option<String>,
        /// Leave out records and components of a BER input that the ASN.1 modules do
        /// not define, and print how many. Without this flag they are an error.
        #[arg(long)]
        skip_unknown: bool,
        /// ASN.1 types to keep as bytes, comma-separated. By default the times and
        /// numbers of 3GPP in a BER input, such as TimeStamp, IMSI and MSISDN, become
        /// datetimes and text, and a value that is not valid is an error.
        #[arg(long, value_name = "TYPES", value_delimiter = ',')]
        raw: Vec<String>,
        /// Write a file for every kind of record in a BER input: `-o cdr.he` gives
        /// `cdr.sGWRecord.he`, `cdr.pGWRecord.he` and so on, with a column per component.
        /// Without this flag, all records are in one file with one column. Needs a type
        /// that is a CHOICE.
        #[arg(long, conflicts_with = "schema")]
        split: bool,
    },

    /// Infer a Tier-1 default schema from an input file and emit it as JSON.
    ///
    /// Writes to `--out` file if specified, otherwise to stdout.
    #[command(arg_required_else_help = true)]
    InferSchema {
        /// Input file (.csv / .json / .parquet / .avro / .avsc / .asn / .asn1)
        input: PathBuf,
        /// The ASN.1 type to convert: a SEQUENCE, SET or CHOICE. Only for .asn / .asn1
        /// inputs. Not needed if the input has only one type that no other type uses.
        #[arg(long = "type", value_name = "NAME")]
        type_name: Option<String>,
        /// More ASN.1 modules that the input refers to: a file, or a directory of
        /// .asn / .asn1 files. Can be given several times.
        #[arg(long = "import", value_name = "PATH")]
        imports: Vec<PathBuf>,
        /// Write schema JSON to this file (stdout if omitted)
        #[arg(long, value_name = "SCHEMA.json")]
        out: Option<PathBuf>,
        /// CSV field delimiter (single ASCII character). Default: ','.
        /// Use ';' for European-style CSV. Ignored for non-CSV inputs.
        #[arg(long, value_name = "CHAR", default_value = ",")]
        delimiter: String,
        /// A text in CSV inputs that means null, such as `-` or `-999`, so that a column
        /// of numbers stays one. Can be given several times. Replaces the default, which
        /// is NULL, null and NA. The empty text always means null. The schema keeps the
        /// texts, so `convert --schema` needs no option for them.
        #[arg(long, value_name = "TEXT", allow_hyphen_values = true)]
        null_value: Vec<String>,
    },

    /// Produce a measured-optimal schema by running the optimizer.
    ///
    /// Picks per-column encodings by measuring them on a representative prefix
    /// of the data (the default `--sample-rows 200000`), then emits the schema
    /// as JSON. Apply it to the full dataset with `convert --schema`. Use
    /// `--sample-rows 0` to measure on the whole file (slow on large inputs:
    /// the picker is O(rows × candidate encodings)).
    /// Writes to `--out` file if specified, otherwise to stdout.
    ///
    /// With several files, the types fit all values of all of them, and the encodings
    /// are those that make the files smallest together. Notes say which files made a
    /// column text or nullable.
    ///
    /// Examples:
    ///   helium optimize-schema events.csv --out events.schema.json
    ///   helium optimize-schema day*.csv --out events.schema.json
    #[command(arg_required_else_help = true)]
    OptimizeSchema {
        /// Input files (.csv / .json / .parquet / .avro), all in the same format
        #[arg(required = true, value_name = "INPUT")]
        inputs: Vec<PathBuf>,
        /// Write schema JSON to this file (stdout if omitted)
        #[arg(long, value_name = "SCHEMA.json")]
        out: Option<PathBuf>,
        /// CSV field delimiter (single ASCII character). Default: ','.
        /// Use ';' for European-style CSV. Ignored for non-CSV inputs.
        #[arg(long, value_name = "CHAR", default_value = ",")]
        delimiter: String,
        /// A text in CSV inputs that means null, such as `-` or `-999`, so that a column
        /// of numbers stays one. Can be given several times. Replaces the default, which
        /// is NULL, null and NA. The empty text always means null. The schema keeps the
        /// texts, so `convert --schema` needs no option for them.
        #[arg(long, value_name = "TEXT", allow_hyphen_values = true)]
        null_value: Vec<String>,
        /// Rows to sample when measuring encodings, in all files together. 0 = all rows.
        /// The types always fit all rows.
        #[arg(long, value_name = "N", default_value_t = cli::optimize_schema::SAMPLE_ROWS)]
        sample_rows: usize,
        /// Global zstd compression level for the emitted schema (1–22).
        /// Omitted = the zstd default (3). Applies to every zstd stage; the
        /// optimizer does not pick the level per column.
        #[arg(long, value_name = "LEVEL")]
        zstd_level: Option<i32>,
    },

    /// Compare compression ratios for different codec terminals on input data.
    ///
    /// Emits a Markdown table with one row per codec.
    #[command(arg_required_else_help = true)]
    Compare {
        /// Input file (.csv / .json / .parquet / .avro)
        input: PathBuf,
        /// Comma-separated codec names (default: zstd,lz4,snappy)
        #[arg(long, default_value = "zstd,lz4,snappy", value_name = "CODEC,...")]
        codecs: String,
        /// CSV field delimiter (single ASCII character). Default: ','.
        /// Use ';' for European-style CSV. Ignored for non-CSV inputs.
        #[arg(long, value_name = "CHAR", default_value = ",")]
        delimiter: String,
    },

    /// Slice (project) a subset of columns from a `.he` file into a new `.he` file.
    ///
    /// The output is a fresh self-contained file containing only the
    /// listed columns, in the given order, preserving each column's encodings
    /// and the source's stripe boundaries. Columns are decoded and re-encoded
    /// (not a raw byte copy).
    ///
    /// Examples:
    ///   helium slice events.he -o subset.he --columns ts,user_id,label
    ///   helium slice events.he -o subset.he --columns ts --catalog ./catalog
    #[command(arg_required_else_help = true)]
    Slice {
        /// Input `.he` file.
        input: PathBuf,
        /// Output `.he` file path.
        #[arg(short = 'o', long, value_name = "OUTPUT")]
        output: PathBuf,
        /// Comma-separated column names to keep, in output order.
        #[arg(long, value_name = "COL,...", value_delimiter = ',', required = true)]
        columns: Vec<String>,
        /// Catalog directory for resolving a catalog-mode input.
        #[arg(long, value_name = "DIR")]
        catalog: Option<PathBuf>,
    },

    /// Verify a `.he` file: read all columns and check CRC integrity.
    #[command(arg_required_else_help = true)]
    Verify {
        /// `.he` file to verify
        file: PathBuf,
        /// Catalog directory for resolving catalog-mode files
        #[arg(long, value_name = "DIR")]
        catalog: Option<PathBuf>,
    },

    /// File-size and value statistics for a `.he` file.
    ///
    /// By default reads each column to compute min/max — pass --no-values
    /// to skip the data scan and only show the size breakdown.
    #[command(arg_required_else_help = true)]
    Stats {
        /// Path to the `.he` file.
        file: PathBuf,
        /// Skip min/max computation (only show byte sizes).
        #[arg(long)]
        no_values: bool,
        /// Emit machine-readable JSON instead of a markdown table.
        #[arg(long)]
        json: bool,
        /// Catalog directory for catalog-mode files.
        #[arg(long, value_name = "DIR")]
        catalog: Option<PathBuf>,
    },

    /// Catalog (shared-schema) administration.
    ///
    /// Manages the directory-backed schema catalog used by catalog-mode
    /// `.he` files.
    #[command(arg_required_else_help = true, subcommand_required = true)]
    Catalog {
        #[command(subcommand)]
        op: CatalogOp,
    },

    /// Run a SQL query against one or more `.he` files via DataFusion.
    ///
    /// Each input file is registered as a DataFusion table. By default the
    /// table name is the filename without the `.he` extension. To override,
    /// use `name=path.he` syntax.
    ///
    /// Examples:
    ///   helium sql "SELECT count(*) FROM hits_1" hits_1.he
    ///   helium sql "SELECT a.id, b.label FROM a JOIN b ON a.id = b.id" a.he b.he
    ///   helium sql "SELECT * FROM events LIMIT 5" events=2026-01.he
    ///
    /// Requires building with --features datafusion.
    #[cfg(feature = "datafusion")]
    #[command(arg_required_else_help = true)]
    Sql {
        /// SQL query to execute.
        query: String,
        /// One or more `.he` files. Each becomes a registered table.
        /// Use `name=path.he` to override the default table name.
        #[arg(required = true)]
        files: Vec<String>,
    },
}

/// Operations on a schema catalog directory.
#[derive(Subcommand)]
enum CatalogOp {
    /// List the BLAKE3 hashes of all schemas registered in <DIR>.
    ///
    /// Prints one 64-char lowercase hex hash per line, sorted lexicographically.
    #[command(arg_required_else_help = true)]
    List {
        /// Catalog directory
        dir: PathBuf,
    },
    /// Verify that every <hash>.json in <DIR> hashes to its filename.
    ///
    /// Exits 0 with `OK: {n} schema(s) registered — {dir}` on success.
    /// Exits non-zero with an error message on any inconsistency.
    #[command(arg_required_else_help = true)]
    Verify {
        /// Catalog directory
        dir: PathBuf,
    },
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

fn main() {
    let cli = Cli::parse();
    let result = match cli.command {
        Commands::Convert {
            input,
            schema,
            strict_schema,
            optimize,
            output,
            from,
            to,
            catalog,
            csv_strict,
            stripe_rows,
            bloom,
            group,
            delimiter,
            null_value,
            asn1,
            type_name,
            skip_unknown,
            raw,
            split,
        } => parse_delimiter(&delimiter).and_then(|delim| {
            cli::convert::run(cli::convert::ConvertOptions {
                input: &input,
                schema_path: schema.as_deref(),
                strict_schema,
                optimize,
                output: &output,
                from_flag: from.as_deref(),
                to_flag: to.as_deref(),
                catalog_dir: catalog.as_deref(),
                csv_strict,
                stripe_rows,
                bloom: &bloom,
                groups: &group
                    .iter()
                    .map(|names| names.split(',').map(str::to_owned).collect())
                    .collect::<Vec<_>>(),
                delimiter: delim,
                null_values: &null_value,
                asn1: &asn1,
                type_name: type_name.as_deref(),
                skip_unknown,
                raw: &raw,
                split,
            })
        }),
        Commands::InferSchema {
            input,
            type_name,
            imports,
            out,
            delimiter,
            null_value,
        } => parse_delimiter(&delimiter).and_then(|delim| {
            cli::infer_schema::run(
                &input,
                type_name.as_deref(),
                &imports,
                out.as_deref(),
                delim,
                &null_value,
            )
        }),
        Commands::OptimizeSchema {
            inputs,
            out,
            delimiter,
            null_value,
            sample_rows,
            zstd_level,
        } => parse_delimiter(&delimiter).and_then(|delim| {
            let opts = cli::loader::LoadOptions {
                delimiter: delim,
                null_values: &null_value,
                ber: None,
            };
            cli::optimize_schema::run(&inputs, out.as_deref(), &opts, sample_rows, zstd_level)
        }),
        Commands::Compare {
            input,
            codecs,
            delimiter,
        } => {
            let codec_list: Vec<String> = codecs.split(',').map(|s| s.trim().to_string()).collect();
            parse_delimiter(&delimiter)
                .and_then(|delim| cli::compare::run(&input, &codec_list, delim))
        }
        Commands::Slice {
            input,
            output,
            columns,
            catalog,
        } => cli::slice::run(&input, &output, &columns, catalog.as_deref()),
        Commands::Verify { file, catalog } => cli::verify::run(&file, catalog.as_deref()),
        Commands::Stats {
            file,
            no_values,
            json,
            catalog,
        } => cli::stats::run(&file, no_values, json, catalog.as_deref()),
        Commands::Catalog { op } => match op {
            CatalogOp::List { dir } => cli::catalog::run_list(&dir),
            CatalogOp::Verify { dir } => cli::catalog::run_verify(&dir),
        },
        #[cfg(feature = "datafusion")]
        Commands::Sql { query, files } => cli::sql::run(&query, &files),
    };

    if let Err(e) = result {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}
