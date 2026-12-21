# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/); the project follows
[Semantic Versioning](https://semver.org/) with the usual pre-1.0 caveat —
**0.x minor releases may include breaking API or on-disk format changes.**

## [Unreleased]

## [0.3.0] — 2026-12-22

The first release on crates.io.

**Files written with 0.2.0 cannot be read, and 0.2.0 cannot read new files**: the header
of `.he` files changed. Write them again from the source. What is said below about
existing files and older builds is for files and builds made between the two releases.

### Fixed
- Importing Avro files with `uuid` columns failed, and decimals with more than 38 digits
  were cut to 38.
- `helium stats` showed decimals wrongly: 12.34 as 12.0000000034.
- pyhelium `write_table` rejected dictionary columns with another index type than
  `uint32`, which includes the categories of pandas, and `fixed_size_binary` columns.
- **Exporting to CSV and JSON wrote wrong times and decimals.** Every time was treated
  as milliseconds, so that microseconds of 2024 became the year 56302, and decimals lost
  their point: 12.34 became `1234`. The `.he` files are correct: export them again.
- Importing times and decimals from CSV and JSON with `--schema` follows the unit and
  scale of the column. `12.3` in a column with two decimal places was read as 1.23, and
  times were always read as milliseconds. A value with more digits than the column can
  hold is now an error. Nullable times and decimals can be imported, also from Parquet,
  and so can Parquet decimals.
- Exporting decimals to Avro failed.
- Parquet export supports decimals, dates and times, which it rejected.
- **Importing Parquet changed the texts `""`, `NA`, `NULL` and `null` to null** in
  columns that allow nulls. Import such files again.
- Exporting `u32` columns to Parquet failed.
- Parquet decimals written with the older annotation only were read as plain integers or
  bytes, and `repeated` fields without a list around them as single values.
- A conversion that fails leaves the output file as it was. It left an empty or
  incomplete file, also in place of an existing one.
- The feature `schema-json` did not compile without `schema-csv`.
- **Avro export changed `U8` columns to booleans**, so that 5 became `true`. They are
  now exported as `int`.
- In JSON columns that mix booleans, numbers and strings, numbers were stored as if they
  were booleans, and importing numbers above 255 failed.
- **Nulls inside lists were changed to 0, "" or an empty value** when data came from
  Arrow, which includes everything pyhelium writes: `[1, null, 3]` was stored as
  `[1, 0, 3]`. Nulls in union variants, and dictionary values that are null, were
  affected too. The files do not record where the nulls were, so write such files
  again from the source. Converting an Arrow array with nulls to a type that does not
  allow them is now an error. Arrow types keep whether list items, map values and
  union variants are nullable. Imports from JSON, Avro, CSV and Parquet were correct.
- **The DuckDB extension returned wrong values** for lists and maps after the first
  2,048 rows of a stripe, for decimals of up to 18 digits, and for times with a time
  zone that are not in microseconds. Lists in lists, and maps, could crash DuckDB. The
  files themselves are correct.
- The DuckDB extension reads nulls in every type it supports. It reported an error for
  nullable times, decimals, dictionaries, lists, structs and maps, so it could not read
  many files from Python. It no longer counts the nulls from the start of the stripe
  for every chunk, which took longer the larger the stripe was.
- Floating-point numbers of 17 digits, such as the average -125.61538461538461,
  could be read with a different last bit from JSON. Importing NDJSON changed such
  values: regenerate files imported from JSON where that matters. SQL queries that
  compare a float column missed rows, because the footer keeps its bounds and
  distinct values as JSON; existing files answer correctly now.
- SQL queries could silently miss rows because whole stripes were skipped when
  they should not have been. Affected were `<>` and `NOT IN` on any column with
  an equality filter; `IN` lists containing NaN, infinity or NULL; range filters
  and `min`/`max` on float columns containing NaN or infinity; and string columns
  with values of 253 bytes or more. Existing files do not record whether a float
  column holds NaN or infinity, so range filters on their float columns now read
  every stripe; rewrite the file to get skipping back.
- SQL scans no longer re-parse the file footer for every stripe, which made
  them quadratic in the stripe count. A filter query over 100 stripes × 105
  columns drops from ~7 s to 0.4 s.
- `read_column` and `read_all` now work for dictionary columns in multi-stripe
  files, by merging the stripes' dictionaries. Files written with an optimized
  schema and `--stripe-rows` could not be exported before.
- CSV export wrote values into the wrong rows for a nullable struct nested in
  another nullable struct: the inner null bitmap was read with the outer row
  number. CSV files exported from such columns should be regenerated.
- CSV, JSON and Avro export of nullable and union columns is now linear in the
  row count instead of quadratic. Exporting 2.4 M rows × 32 columns to CSV takes
  ~7 s; previously it did not finish within two minutes.
- Converting a sliced Arrow list, map or union column failed or picked up rows
  outside the slice. pyhelium `write_table(..., stripe_rows=N)` could not write
  list columns because of it.
- pyhelium `write_table` failed with a `PanicException` for a slice of a table that has
  a struct inside another struct.
- pyhelium `write_table` failed with its default settings when the optimizer chose
  a dictionary for a column. `read_table` now returns such columns with the type
  they were written with.
- Files with dictionary columns, which the optimizer creates, could not be exported
  to Avro or Parquet, and `convert --schema` could not fill such columns from Avro.
- The optimizer could choose an encoding that works for its sample but not for other
  data, such as one that rejects negative numbers. `convert --schema` then failed
  when a later row, or another file, held such a value. It now only considers
  encodings that accept any data. File sizes do not change.
- A column that is empty in the optimizer's sample got an arbitrary encoding, which
  could make later data several times larger. It now gets the default for its type.
- Schema inference for JSON reads all records instead of the first 1,000. A null, a
  new field or a different number type further down made loading fail.
- `write_avro_data` now reports a missing first column instead of writing an
  empty file.

### Added
- `helium convert --optimize` chooses the encodings by measuring them on the first rows,
  in one step instead of `optimize-schema` and `--schema`.
- Types for 16-bit floats (`f16`), decimals of up to 76 digits (`Decimal256`), times of
  day (`Time`), `Duration` and `Uuid`. They are kept by Arrow, pyhelium, SQL and Parquet.
  Parquet has no durations, so they are exported to it as integers. DuckDB has no 16-bit
  floats and no decimals of more than 38 digits, and shows those as `FLOAT` and
  `VARCHAR`. Older builds cannot read files that use these types.
- `uuid`, a coder for UUIDs. Random UUIDs (version 4) take 15.3 bytes, against 19.0 as text
  in a `.he` file, and version 7 with a new time every row 9.5 against 15.3. UUIDs that
  repeat, such as the ids of devices, are stored once per block.
- Columns in CSV and JSON whose values are all UUIDs in lower case with hyphens are
  imported as `Uuid`. They are exported as the same text.
- Maps can have keys of any type without nested values, for example dates.
- **Parquet import and export of nested columns**: lists, structs and maps in any
  combination, with nulls at every level. Unions cannot be exported, because Parquet has
  none. `ParquetReader` reads the files in chunks from Rust.
- `HeliumReader::shared_bytes` returns the bytes saved by storing equal pieces once.
- A boolean type, `LogicalType::Bool`. pyhelium can write boolean columns, which were an
  error. Arrow, SQL, DuckDB, JSON, Avro and Parquet keep the type in both directions.
  Older builds cannot read files that use it.
- `HeliumWriter::write_columns` encodes the columns of a stripe on several threads.
  `helium convert` and pyhelium use it. `with_threads` limits the threads, also for
  `Optimizer`, which now works on several columns at the same time.
- pyhelium: `optimize_schema(table)` chooses encodings once, and `write_table(...,
  schema=...)` reuses them for other tables of the same kind. `write_table` also takes
  `threads` and `sample_rows`.
- `decimal_float`, a coder for floats that come from decimal text. It stores their
  digits as integers and compresses those with `pcodec`. It recognises a fixed number
  of decimal places (`%.3f`) and a fixed number of significant digits (`%g`, the
  default of C++ streams), and falls back to `pcodec` for anything else. The idea is
  that of ALP, with an exact division instead of a multiplication. It is now the
  default for float columns and a candidate for the optimizer. Reading is about as
  fast as with `pcodec`. Writing a float column takes up to twice as long, and three
  to five times as long in stripes of 1,000 rows. Together with the dictionaries for
  floats (see below) the 11 DoNext files shrink by 15 % (first 100,000 rows) and 18 %
  (first 1 M rows). Older builds cannot read files that use it.
- `PhysicalColumnStats::lower_bound`, `upper_bound`, `exact_min` and `exact_max`
  return a statistic only when it really bounds the data; `min` and `max` leave
  out NaN and infinity and shorten long strings. `has_non_finite` reports the
  former.
- `HeliumWriter::with_bloom_filters`, `helium convert --bloom COLUMNS` and
  pyhelium `write_table(..., bloom_filters=[...])` write Bloom filters for the
  named columns.
- `=` and `IN` on dictionary and binary columns can skip stripes.
- `HeliumReader::bloom_filter_bytes`; `helium stats` shows the size of the Bloom
  filters, and `helium verify` checks them.
- `FileMetadata`, `HeliumReader::metadata` and `HeliumReader::from_metadata`:
  open several readers over one file while parsing its header and footer once.

### Changed
- **Parquet import is 12 to 16 times as fast** and uses less memory: 1.7 s instead of
  21 to 28 s for 1 M rows of 105 columns. The resulting files are the same.
- Importing Parquet with `--schema` reports columns that are not in the file, unless
  they allow nulls, and times or dates in another unit than the schema's. Both gave
  wrong values. Fields of structs are matched by name.
- Files are smaller when columns have nulls: 2 % for the DoNext files with 100,000 rows
  per stripe, 5 % with 2,000. The null flags take one bit per row before compression.
  Equal pieces of a file are stored once, for example the null flags of columns that are
  measured together, or a column that never changes in several stripes. Reading takes
  about 20 % less CPU time with 100,000 rows per stripe, 5 to 11 % less with 2,000. Older
  builds can read such files.
- `bitpack_auto` and `bitpack_fixed` are faster. Their output is the same.
- `helium stats` shows the bytes that several columns share. They count for each of
  these columns, so the percentages can add up to more than 100.
- Booleans imported from JSON, Avro and Parquet have the new type instead of `U8`, so
  they are exported as `true` and `false` instead of 1 and 0. Files written earlier keep
  their integer columns.
- pyhelium `write_table` chooses encodings on 100,000 rows spread over the table
  instead of all rows (`sample_rows=0` restores that), and no longer blocks other
  Python threads while it works. Together with a faster hash function and fewer
  attempts with `gorilla`, which is slow and rarely wins, writing the
  DoNext files with 250,000 to 1 M rows takes a quarter to a half of the CPU time, and
  with 8 threads less than a tenth of the wall time. The files are 0.6 % smaller in
  total.
- The optimizer also builds dictionaries for floating-point columns. Averages repeat
  often, but have too many digits for `pcodec`. The 11 DoNext files (first 100,000
  rows) shrink by 9 % in total, `Mobile/iperf_data` by 18 % at 1 M rows.
- `LogicalColumn::dict_encode_primitive` accepts floats and sorts the dictionary,
  which makes the indices of slowly changing columns compress better.
- SQL sees dictionary columns of numbers as plain numbers, so that functions such as
  `abs` and `median` work on them. Range filters can skip stripes of dictionary
  columns.
- `arrow::decode_dictionaries` and `arrow::to_arrow_array_as` do the same for users
  of the Arrow bridge.
- **Bloom filters are no longer written by default.** They were up to 22 % of a
  file, and every query had to load them. Files now keep only small sets of
  distinct values (at most 256 values and 8 KB of text per column and stripe) in
  the footer; Bloom filters are opt-in per column, stored outside the footer, and
  read only by queries that compare the column. `=` on a column with many
  distinct values reads every stripe that min/max cannot rule out, unless the
  file was written with a Bloom filter for it. On the DoNext `cell_data` set with
  24 stripes the footer shrinks from 16.0 MB to 46 KB; opening a file with 100
  stripes × 105 columns takes 0.04 s instead of 0.39 s. Filters in existing files
  still work, and older builds can read new files.
- `HeliumReader::stripe_column_filter` takes `&mut self` and returns a `Result`,
  because it may read from the file.
- `HeliumPruningStatistics::column_filters` is gone; filters are loaded on demand.
- `pco` upgraded from 1.0 to 1.1, which recognises more decimal-like floating
  point data. On the DoNext `cell_data` set the column data shrinks 28 % (55.2 MB
  to 39.9 MB). Builds using either
  version read that file from the other.
- `HeliumExec::new` takes a `FileMetadata` instead of a schema.
- The optimizer no longer searches the zstd compression level per column (it
  used to also try level 6 on byte buffers). The zstd level is now a single
  **global** setting, defaulting to the zstd default (3). Set it via
  `Optimizer::with_zstd_level(n)`, the new `helium optimize-schema --zstd-level N`
  flag, or pyhelium `write_table(..., zstd_level=N)`. Omitting it leaves the
  emitted pipelines parameter-free (level 3).

## [0.2.0] — 2026-05-30

### Changed
- `helium optimize-schema` now measures encodings on a **sampled prefix** by
  default (`--sample-rows 200000`); pass `--sample-rows 0` to use the whole
  file. Sampling reads only the prefix, so picking a schema for a large file no
  longer scans it end-to-end. The emitted schema still applies to the full
  dataset via `convert --schema`.
- `pcodec` now accepts **all integer widths** (`i8`–`i64`, `u8`–`u64`) plus
  `f32`/`f64` (was `i32`/`i64`/`u32`/`u64`/`f32`/`f64`). 8-bit types are enabled
  via pco's opt-in. (`f16` still pending — Helium has no `F16` type; see ROADMAP.)

### Added
- `docs/ROADMAP.md` — forward-looking plan (SIMD coders, parallel query
  execution, `f16`, object-store backends).

## [0.1.0] — 2026-05-30

Initial public release.

### Compression

- Typed coder pipeline with a block / non-block split and statically validated
  stage ordering.
- Reference coders: `delta`, `delta_of_delta`, `leb128`, `rle`, `deltamin`,
  `bitpack_fixed`, `bitpack_auto`, `gorilla` (float XOR), `elias_fano`, `zstd`,
  `lz4`, `snappy`, `pcodec`.
- Standard self-describing codec API — `helium::compress` / `helium::decompress`.

### Schema & types

- Logical/physical schema split; JSON-serializable schemas embedded in the file.
- Recursive logical types — `Struct`, `List`, `Map`, `Nullable`, `Union`,
  `Dictionary` — plus semantic `Decimal128`, `Date`, and `Datetime`.
- Source-format adapters: Avro, CSV, JSON, Parquet → `Schema`.
- Measured-optimal encoding picker (optimizer).

### File format (`.he`)

- Two storage modes selected by a flags byte: **self-contained** (default,
  schema embedded) and **catalog mode** (opt-in, external schema). Schema
  header and footer are zstd-compressed; per-column and footer CRC32C
  integrity checks.
- Multi-stripe (row groups) with per-stripe min/max, null counts, and
  containment (DistinctSet / Bloom) filters for predicate pushdown.
- Column pruning on read and **zero-copy column projection** ("slice").
- Opt-in shared-schema catalog (hash-referenced catalog-mode files).

### Query

- Arrow `ArrayRef` ↔ `LogicalColumn` bridge.
- DataFusion `TableProvider` — SQL over `.he` files with projection / filter
  pushdown and metadata-only `count(*)` / `min` / `max`.

### Tooling & quality

- `helium` CLI: `convert`, `verify`, `stats`, `slice`, `sql`, `catalog`,
  `infer-schema`, `optimize-schema`.
- Property/fuzz round-trip tests (arbtest), criterion benchmarks, and
  per-coder compression reports.
- Library + binary deny `unwrap`/`expect`/`panic`; `cargo fmt` / `clippy`
  clean.

[0.3.0]: https://github.com/vectorsss/helium-columnar/releases/tag/v0.3.0
[0.2.0]: https://github.com/vectorsss/helium-columnar/releases/tag/v0.2.0
[0.1.0]: https://github.com/vectorsss/helium-columnar/releases/tag/v0.1.0
