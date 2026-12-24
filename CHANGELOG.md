# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/); the project follows
[Semantic Versioning](https://semver.org/) with the usual pre-1.0 caveat —
**0.x minor releases may include breaking API or on-disk format changes.**

## [Unreleased]

### Fixed
- CSV files: integers with leading zeros or a plus sign, and those too long for 64 bits,
  such as `007` or a 20-digit ICCID, are read as strings. They were read as numbers,
  which changed them.
- CSV files: the type of a column is chosen from all of its values, not from the first
  1,000 rows, so a later value of another form no longer stops the conversion.
  `CsvInferOptions::max_rows` is gone.
- CSV files: a column without a name in the header is called `col_` and its position
  instead of being an error.
- Errors about the schema of an input file say what is wrong with it.

### Added
- The coder `datetime_text`, the new default for strings. It stores datetimes such as
  `2023-02-02 17:50:52.832999` or `2017.12.14_17.49.58` as integers and gives back the
  same text; other strings use zstd as before. Version 0.1.0 cannot read files that use
  it.
- `helium convert records.ber -o records.he --asn1 records.asn --asn1 modules/` reads
  records in BER and DER, such as the charging records in 3GPP TS 32.298. Tags that the
  modules do not define are an error, or are left out and counted with `--skip-unknown`.
  The times and numbers of 3GPP, such as `TimeStamp`, `IMSI` and `MSISDN`, become
  datetimes and text; `--raw TYPE` keeps the bytes. Files can have the headers of
  TS 32.297. `--split` writes a file for every kind of record.
- Columns that repeat together, such as the operator, frequency and ID of a cell, can be
  stored as a table of their distinct rows and a number per row. `convert --optimize`,
  `optimize-schema` and `Optimizer` find such columns and keep them in the schema, so
  that one choice serves all files of the same kind. To name them yourself, use
  `helium convert --group operator,frequency,cell_id` or `Schema::with_column_groups`.
  Version 0.1.0 cannot read files that use it; other files do not change.
- `Union` columns can be exported to Parquet. They become a struct with a nullable field
  per variant, one of which is set in each row.
- `helium infer-schema records.asn --import modules/` makes a schema from ASN.1 modules.
  Both are also in the library, as `helium::schema::asn1` (feature `schema-asn1`).
- `helium optimize-schema day1.csv day2.csv --out s.json` makes one schema for several
  files. The types fit all of their values, and the encodings are the ones that make the
  files smallest together. In the library: `CsvInferrer`, `JsonInferrer` and
  `Optimizer::optimize_files`.
- `--null-value TEXT` for `convert`, `infer-schema` and `optimize-schema` names a text in
  CSV files that means null, such as `-`, so that a column of numbers stays one. It
  replaces the default, which is `NULL`, `null` and `NA`. The schema keeps the texts as
  `null_values`, so `convert --schema` needs no option for them. In the library:
  `Schema::with_null_values`.
- `helium convert --strict-schema` makes the schema of `--schema` a contract: values that
  do not fit it, and columns that it does not have, are an error.
- `read_avro_schema` reads only the header of an Avro file.

### Changed
- `helium convert --schema` no longer fails if a value does not fit the schema, such as a
  null or text in a column that had only numbers in another file. The column gets a type
  that all values fit, and a warning names it. Columns that the schema does not have are
  left out as before, now with a warning.

### Fixed
- `helium convert --schema` changed values without a message: `007` became `7`, integers
  beyond 2^53 were rounded in a column of floats, and `true` in JSON became `1`.
- Dates and times in Parquet and Avro files became numbers without a meaning, such as
  `20811`, if the schema of `--schema` had text for them. They now stay times, with a
  warning. Times in another unit are converted if that does not change them.
- JSON fields with more than three kinds of values, such as integers, fractions, text and
  arrays, could not be converted, or became text. They are now a `Union`.
- JSON fields with booleans and numbers became numbers, and large integers were rounded
  if the field also had fractions. Both are now a `Union`. Fields with integers, fractions
  and text, and integers beyond the range of `i64`, can be converted.

## [0.1.0] — 2026-12-22

The first release. `.he` files from earlier builds may have to be written again.

### Compression
- Typed pipelines of coders: `delta`, `delta_of_delta`, `leb128`, `rle`, `deltamin`,
  `bitpack_fixed`, `bitpack_auto`, `gorilla`, `elias_fano`, `zstd`, `lz4`, `snappy`,
  `pcodec`, `decimal_float` for floats that come from decimal text, and `uuid`.
- `helium::compress` and `helium::decompress` for single arrays, without a schema.
- An optimizer that chooses the encoding of every column by measuring candidates on a
  sample.

### Types
- Integers, `f16`, `f32`, `f64`, `Bool`, `Utf8`, `Binary`, `Decimal128`, `Decimal256`,
  `Date`, `Datetime`, `Time`, `Duration` and `Uuid`.
- `Struct`, `List`, `Map`, `Nullable`, `Union` and `Dictionary`, nested in any way.

### Files
- `.he` files with the schema inside, or with a reference to a shared catalog of schemas.
- Stripes with minimum, maximum, null count and small sets of distinct values, so that
  queries can skip them. Bloom filters for the columns that ask for them.
- Checksums over the schema, the footer and every column.
- Reading and copying single columns without touching the others.

### Import, export and queries
- CSV, JSON, Avro and Parquet in both directions, nested data included.
- An Arrow bridge, and SQL through a DataFusion `TableProvider`.
- The `helium` command: `convert`, `infer-schema`, `optimize-schema`, `compare`, `slice`,
  `verify`, `stats`, `catalog` and `sql`.
- In the repository, but not published yet: Python bindings and a DuckDB extension.

[0.1.0]: https://github.com/vectorsss/helium-columnar/releases/tag/v0.1.0
