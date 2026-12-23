//! Source-format → Helium schema conversion tools.
//!
//! Converts external schema and data formats into Helium [`crate::Schema`]
//! objects suitable for use with [`crate::HeliumWriter`] / [`crate::HeliumReader`].
//!
//! # Adapters (feature flags)
//!
//! | Feature | Module | Entry point |
//! |---|---|---|
//! | `schema-avro` *(default)* | `avro` | `avsc_to_schema` |
//! | `schema-csv` | `csv` | `csv::schema_from_csv` |
//! | `schema-json` | `json` | `json::schema_from_json` |
//! | `schema-parquet` | `parquet` | `parquet::schema_from_parquet` |
//! | `schema-asn1` | `asn1` | `asn1::Asn1Modules::schema`, `asn1::Asn1Modules::ber_decoder` |
//!
//! Cargo.toml examples:
//! ```toml
//! # All adapters:
//! helium-columnar = { version = "0.1", features = ["schema-avro", "schema-csv", "schema-json", "schema-parquet", "schema-asn1"] }
//! # CSV only (no Avro):
//! helium-columnar = { version = "0.1", default-features = false, features = ["schema-csv"] }
//! ```
//!
//! # Architecture
//!
//! The adapters read other formats into Helium's types, and write them back. They
//! are not needed to read and write `.he` files.  Format-specific dependencies (e.g. `csv`, `parquet`) are optional
//! and stay out of the default dependency closure.
//!
//! # Default encoding policy
//!
//! All adapters call `encodings::default_encodings` — a single shared
//! module — to assign sensible per-type compression pipelines.  See that
//! module for the full policy table.

/// Shared default-encoding policy used by every format adapter.
///
/// See [`encodings::default_encodings`] for the full policy table.
pub mod encodings;

#[cfg(any(
    feature = "schema-avro",
    feature = "schema-csv",
    feature = "schema-json"
))]
mod row_view;

#[cfg(any(feature = "schema-csv", feature = "schema-json"))]
mod text;

/// Avro `.avsc` → Helium [`crate::Schema`] parser.
///
/// Feature flag: `schema-avro` (default).
#[cfg(feature = "schema-avro")]
pub mod avro;

/// CSV type-inferrer.
///
/// Feature flag: `schema-csv`.
#[cfg(feature = "schema-csv")]
pub mod csv;

/// ASN.1 modules → Helium [`crate::Schema`] converter, and a reader for BER and DER.
///
/// Feature flag: `schema-asn1`.
#[cfg(feature = "schema-asn1")]
pub mod asn1;

/// JSON / NDJSON type-inferrer.
///
/// Feature flag: `schema-json`.
#[cfg(feature = "schema-json")]
pub mod json;

/// Parquet schema → Helium [`crate::Schema`] translator.
///
/// Feature flag: `schema-parquet`.
#[cfg(feature = "schema-parquet")]
pub mod parquet;

// Convenience re-exports from the Avro adapter.
#[cfg(feature = "schema-avro")]
pub use avro::{
    avsc_to_logical_type, avsc_to_schema, read_avro_data, read_avro_data_chunked, read_avro_schema,
    write_avro_data,
};
