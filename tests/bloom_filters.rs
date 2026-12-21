//! Bloom filters: written only on request, stored outside the footer, and read
//! only when asked for.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Cursor;

use helium::{
    CoderRegistry, CoderSpec, ColumnData, ColumnSpec, ContainmentFilter, DataType, FieldSpec,
    HeliumError, HeliumReader, HeliumWriter, LogicalColumn, LogicalType, MinMaxValue, Schema,
    filter_might_contain_mmv,
};

const STRIPES: i64 = 3;
const ROWS: i64 = 1000;

fn ints() -> Vec<CoderSpec> {
    vec![
        CoderSpec::new("delta"),
        CoderSpec::new("leb128"),
        CoderSpec::new("zstd"),
    ]
}

fn i64_type() -> LogicalType {
    LogicalType::Primitive {
        data_type: DataType::I64,
    }
}

/// `id` and `other` have 1000 distinct values per stripe, `kind` has 5.
fn schema() -> Schema {
    Schema::new(vec![
        ColumnSpec::new("id", i64_type(), vec![ints()]),
        ColumnSpec::new("kind", i64_type(), vec![ints()]),
        ColumnSpec::new("other", i64_type(), vec![ints()]),
    ])
}

fn write(bloom: &[&str]) -> Vec<u8> {
    let registry = CoderRegistry::default();
    let mut w = HeliumWriter::new(Cursor::new(Vec::new()), schema(), &registry)
        .unwrap()
        .with_bloom_filters(bloom)
        .unwrap();
    for stripe in 0..STRIPES {
        if stripe > 0 {
            w.finish_stripe().unwrap();
        }
        let ids: Vec<i64> = (0..ROWS).map(|i| i * STRIPES + stripe).collect();
        let kinds = ids.iter().map(|i| i % 5).collect();
        for (name, values) in [("id", ids.clone()), ("kind", kinds), ("other", ids)] {
            w.write_column(name, LogicalColumn::Primitive(ColumnData::I64(values)))
                .unwrap();
        }
    }
    w.finish().unwrap().into_inner()
}

fn open(bytes: &[u8]) -> HeliumReader<Cursor<&[u8]>> {
    HeliumReader::new(Cursor::new(bytes), &CoderRegistry::default()).unwrap()
}

fn filter(
    r: &mut HeliumReader<Cursor<&[u8]>>,
    stripe: usize,
    name: &str,
) -> Option<ContainmentFilter> {
    r.stripe_column_filter(stripe, name).unwrap().remove(0)
}

#[test]
fn only_requested_columns_get_bloom_filters() {
    let plain = write(&[]);
    let mut r = open(&plain);
    assert_eq!(r.bloom_filter_bytes(), 0);
    assert!(filter(&mut r, 0, "id").is_none());
    assert!(matches!(
        filter(&mut r, 0, "kind"),
        Some(ContainmentFilter::DistinctSet(set)) if set.len() == 5
    ));

    let with = write(&["id", "kind"]);
    let mut r = open(&with);
    assert!(matches!(
        filter(&mut r, 0, "id"),
        Some(ContainmentFilter::Bloom { .. })
    ));
    assert!(
        matches!(
            filter(&mut r, 0, "kind"),
            Some(ContainmentFilter::DistinctSet(_))
        ),
        "an exact set is smaller and better than a Bloom filter"
    );
    assert!(filter(&mut r, 0, "other").is_none());

    // The filters are the only difference, and they do not grow the footer by
    // more than their locations.
    let bloom_bytes = r.bloom_filter_bytes();
    let ((h0, b0, f0), (h1, b1, f1)) = (open(&plain).region_sizes(), r.region_sizes());
    assert_eq!(h0, h1);
    assert_eq!(b0 + bloom_bytes, b1);
    assert!(f1 - f0 < 200, "footer grew from {f0} to {f1}");
}

#[test]
fn bloom_filters_separate_stripes() {
    let bytes = write(&["id"]);
    let mut r = open(&bytes);
    let filters: Vec<ContainmentFilter> = (0..STRIPES as usize)
        .map(|s| filter(&mut r, s, "id").unwrap())
        .collect();
    let mut false_positives = 0;
    for value in 0..ROWS * STRIPES {
        for (stripe, f) in filters.iter().enumerate() {
            let hit = filter_might_contain_mmv(f, &MinMaxValue::I64(value));
            if value % STRIPES == stripe as i64 {
                assert!(hit, "stripe {stripe} contains {value}");
            } else {
                false_positives += i64::from(hit);
            }
        }
    }
    // Sized for 1 %.
    let rate = false_positives as f64 / (ROWS * STRIPES * (STRIPES - 1)) as f64;
    assert!(rate < 0.02, "false-positive rate {rate}");
}

#[test]
fn repeated_values_do_not_enlarge_the_filter() {
    let schema = Schema::new(vec![ColumnSpec::new("id", i64_type(), vec![ints()])]);
    let registry = CoderRegistry::default();
    let mut w = HeliumWriter::new(Cursor::new(Vec::new()), schema, &registry)
        .unwrap()
        .with_bloom_filters(&["id"])
        .unwrap();
    let values = (0..100_000).map(|i| i % 1000).collect();
    w.write_column("id", LogicalColumn::Primitive(ColumnData::I64(values)))
        .unwrap();
    let bytes = w.finish().unwrap().into_inner();
    // 1000 distinct values at 1.2 bytes each.
    let size = open(&bytes).bloom_filter_bytes();
    assert!((1100..1300).contains(&size), "{size} bytes");
}

#[test]
fn long_values_do_not_fill_the_footer() {
    let schema = Schema::new(vec![ColumnSpec::new(
        "payload",
        LogicalType::Utf8,
        vec![vec![CoderSpec::new("leb128")], vec![CoderSpec::new("zstd")]],
    )]);
    let registry = CoderRegistry::default();
    let mut w = HeliumWriter::new(Cursor::new(Vec::new()), schema, &registry).unwrap();
    let values = (0..100).map(|i| format!("{i}").repeat(2000)).collect();
    w.write_column("payload", LogicalColumn::Utf8(values))
        .unwrap();
    let bytes = w.finish().unwrap().into_inner();
    let filters = open(&bytes).stripe_column_filter(0, "payload").unwrap();
    assert_eq!(filters, vec![None, None]);
}

#[test]
fn unsupported_requests_are_rejected() {
    let schema = Schema::new(vec![
        ColumnSpec::new("id", i64_type(), vec![ints()]),
        ColumnSpec::new(
            "nested",
            LogicalType::Struct {
                fields: vec![FieldSpec::new("a", i64_type(), vec![ints()])],
            },
            vec![],
        ),
        ColumnSpec::new(
            "price",
            LogicalType::Decimal128 {
                precision: 10,
                scale: 2,
            },
            vec![ints(), ints()],
        ),
    ]);
    let registry = CoderRegistry::default();
    for (column, reason) in [
        ("missing", "not in schema"),
        ("nested", "cannot have a Bloom filter"),
        ("price", "cannot have a Bloom filter"),
    ] {
        let err = HeliumWriter::new(Cursor::new(Vec::new()), schema.clone(), &registry)
            .unwrap()
            .with_bloom_filters(&["id", column])
            .unwrap_err();
        assert!(
            matches!(&err, HeliumError::Schema { column: c, reason: r }
                if c == column && r.contains(reason)),
            "{column}: {err}"
        );
    }
}

#[test]
fn filters_disabled_wins_over_a_bloom_request() {
    let registry = CoderRegistry::default();
    let mut w = HeliumWriter::new(Cursor::new(Vec::new()), schema(), &registry)
        .unwrap()
        .with_filters_disabled()
        .with_bloom_filters(&["id"])
        .unwrap();
    for name in ["id", "kind", "other"] {
        let values = (0..ROWS).collect();
        w.write_column(name, LogicalColumn::Primitive(ColumnData::I64(values)))
            .unwrap();
    }
    let bytes = w.finish().unwrap().into_inner();
    let mut r = open(&bytes);
    assert_eq!(r.bloom_filter_bytes(), 0);
    assert!(filter(&mut r, 0, "kind").is_none());
}

#[test]
fn slices_keep_bloom_filters() {
    let bytes = write(&["id", "other"]);
    let sliced = open(&bytes)
        .project_to(
            &["other", "kind"],
            Cursor::new(Vec::new()),
            &CoderRegistry::default(),
        )
        .unwrap()
        .into_inner();
    let (mut source, mut slice) = (open(&bytes), open(&sliced));
    assert_eq!(source.bloom_filter_bytes(), 2 * slice.bloom_filter_bytes());
    for stripe in 0..STRIPES as usize {
        for name in ["other", "kind"] {
            assert_eq!(
                filter(&mut slice, stripe, name).unwrap(),
                filter(&mut source, stripe, name).unwrap(),
            );
        }
    }
    assert_eq!(
        slice.read_column("other").unwrap(),
        source.read_column("other").unwrap()
    );
}

#[test]
fn damaged_filter_is_reported_and_data_stays_readable() {
    let mut bytes = write(&["id"]);
    let (_, _, footer) = open(&bytes).region_sizes();
    let last_filter_byte = bytes.len() - footer as usize - 1;
    bytes[last_filter_byte] ^= 0xff;

    let mut r = open(&bytes);
    let last = STRIPES as usize - 1;
    assert!(r.stripe_column_filter(0, "id").is_ok());
    let err = r.stripe_column_filter(last, "id").unwrap_err();
    assert!(matches!(err, HeliumError::Corrupted { .. }), "{err}");
    assert!(r.read_column("id").is_ok());
    assert!(r.stripe_column_filter(last + 1, "id").is_err());
}

/// Files written before Bloom filters had their own section carry them inside
/// the footer JSON.
#[test]
fn bloom_filters_inside_the_footer_still_work() {
    let bytes = write(&["id"]);
    let mut r = open(&bytes);
    let expected: Vec<_> = (0..STRIPES as usize)
        .map(|s| filter(&mut r, s, "id").unwrap())
        .collect();

    // Rebuild the file the old way: filters inline, nothing after the body.
    let (header, body, footer) = r.region_sizes();
    let data_end = (header + body - r.bloom_filter_bytes()) as usize;
    let footer_start = (header + body) as usize;
    let trailer = bytes.len() - 20;
    assert_eq!(bytes.len(), footer_start + footer as usize);
    let json = zstd::decode_all(&bytes[footer_start..trailer]).unwrap();
    let mut json: serde_json::Value = serde_json::from_slice(&json).unwrap();
    for (stripe, f) in expected.iter().enumerate() {
        let leaf = &mut json["stripes"][stripe]["columns"][0]["physical"][0];
        assert!(leaf.as_object_mut().unwrap().remove("bloom").is_some());
        leaf["filter"] = serde_json::to_value(f).unwrap();
    }
    let new_footer = zstd::encode_all(&serde_json::to_vec(&json).unwrap()[..], 3).unwrap();
    let mut old = bytes[..data_end].to_vec();
    old.extend(&new_footer);
    old.extend((new_footer.len() as u64).to_le_bytes());
    old.extend(crc32c::crc32c(&new_footer).to_le_bytes());
    old.extend(&bytes[..8]);

    let mut r = open(&old);
    assert_eq!(r.bloom_filter_bytes(), 0);
    for (stripe, f) in expected.iter().enumerate() {
        assert_eq!(&filter(&mut r, stripe, "id").unwrap(), f);
    }
    // Slicing moves them to the new place.
    let sliced = r
        .project_to(&["id"], Cursor::new(Vec::new()), &CoderRegistry::default())
        .unwrap()
        .into_inner();
    let mut r = open(&sliced);
    assert!(r.bloom_filter_bytes() > 0);
    assert_eq!(&filter(&mut r, 0, "id").unwrap(), &expected[0]);
}
