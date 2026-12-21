//! Pruning must never change a query's answer.
//!
//! Every query here runs against two files with the same rows and stripes: one
//! with statistics and filters, one without either (so every stripe is read).
//! The results must match.

#![cfg(feature = "datafusion")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::SessionContext;
use helium::sql::HeliumTableProvider;
use helium::{
    CoderRegistry, CoderSpec, ColumnData, ColumnSpec, DataType, HeliumWriter, I256, LogicalColumn,
    LogicalType, Schema, TimeUnit, f16,
};
use tempfile::TempDir;

/// SplitMix64: enough randomness for test data, and the same on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A value in `lo..hi`.
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo) as u64) as i64
    }

    fn percent(&mut self, p: i64) -> bool {
        self.range(0, 100) < p
    }

    fn pick<'a>(&mut self, options: &[&'a str]) -> &'a str {
        options[self.range(0, options.len() as i64) as usize]
    }
}

fn zstd() -> Vec<CoderSpec> {
    vec![CoderSpec::new("leb128"), CoderSpec::new("zstd")]
}

fn prim(data_type: DataType) -> LogicalType {
    LogicalType::Primitive { data_type }
}

fn nullable(inner: LogicalType) -> LogicalType {
    LogicalType::Nullable {
        inner: Box::new(inner),
    }
}

fn dictionary(inner: LogicalType) -> LogicalType {
    LogicalType::Dictionary {
        inner: Box::new(inner),
    }
}

/// `f`: floats with NaN, infinities and both zeros. `n`: nullable integers.
/// `s`: strings, some longer than the footer keeps. `d`: dictionary strings.
/// `k`: nullable dictionary integers. `h`: mostly distinct integers, with a Bloom
/// filter. `x`: floats with many digits. `e`: the same, as a nullable dictionary.
/// `b`: nullable booleans. `c`: booleans. `g`: nullable 16-bit floats. `i`: nullable
/// UUIDs. `j`: dictionary UUIDs. `l`: times of day. `m`: durations. `o`: decimals.
/// `p`: decimals with 256 bits.
fn schema() -> Schema {
    let floats = vec![CoderSpec::new("gorilla"), CoderSpec::new("zstd")];
    let bytes = vec![CoderSpec::new("zstd")];
    let ints = vec![
        CoderSpec::new("delta"),
        CoderSpec::new("leb128"),
        CoderSpec::new("zstd"),
    ];
    Schema::new(vec![
        ColumnSpec::new("f", prim(DataType::F64), vec![floats.clone()]),
        ColumnSpec::new("x", prim(DataType::F64), vec![floats.clone()]),
        ColumnSpec::new(
            "e",
            nullable(dictionary(prim(DataType::F64))),
            vec![zstd(), floats, zstd()],
        ),
        ColumnSpec::new(
            "n",
            nullable(prim(DataType::I64)),
            vec![zstd(), ints.clone()],
        ),
        ColumnSpec::new("s", LogicalType::Utf8, vec![zstd(), bytes.clone()]),
        ColumnSpec::new(
            "d",
            dictionary(LogicalType::Utf8),
            vec![zstd(), bytes, zstd()],
        ),
        ColumnSpec::new(
            "k",
            nullable(dictionary(prim(DataType::I64))),
            vec![zstd(), ints.clone(), zstd()],
        ),
        ColumnSpec::new("h", prim(DataType::I64), vec![ints]),
        ColumnSpec::new("b", nullable(LogicalType::Bool), vec![zstd(), zstd()]),
        ColumnSpec::new("c", LogicalType::Bool, vec![zstd()]),
        with_defaults("g", nullable(prim(DataType::F16))),
        with_defaults("i", nullable(LogicalType::Uuid)),
        with_defaults("j", dictionary(LogicalType::Uuid)),
        with_defaults(
            "l",
            LogicalType::Time {
                unit: TimeUnit::Millis,
            },
        ),
        with_defaults(
            "m",
            LogicalType::Duration {
                unit: TimeUnit::Micros,
            },
        ),
        with_defaults(
            "o",
            LogicalType::Decimal128 {
                precision: 30,
                scale: 2,
            },
        ),
        with_defaults(
            "p",
            LogicalType::Decimal256 {
                precision: 60,
                scale: 2,
            },
        ),
    ])
}

fn with_defaults(name: &str, lt: LogicalType) -> ColumnSpec {
    let encodings = helium::schema::encodings::default_encodings(&lt);
    ColumnSpec::new(name, lt, encodings)
}

/// A UUID that grows with `v`; the top bit is set for half of them.
fn uuid(v: i64) -> u128 {
    ((v + 1) as u128) * (u128::MAX / 26)
}

/// A decimal that grows with `v` and needs more than 64 bits.
const WIDE: i128 = 10i128.pow(25);

/// A number that needs 17 digits, such as -125.61538461538461. It grows with `v`.
fn average(v: i64) -> f64 {
    (v * 97 - 12_001) as f64 / 91.0
}

/// Stripe `stripe` draws from a shifted value range, so predicates separate
/// some stripes and not others.
fn stripe_columns(rng: &mut Rng, stripe: i64, rows: usize) -> Vec<(&'static str, LogicalColumn)> {
    let base = stripe * 4;
    let f = (0..rows)
        .map(|_| match rng.range(0, 400) {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => f64::NEG_INFINITY,
            3 => -0.0,
            4 => 0.0,
            _ => (base + rng.range(0, 6)) as f64,
        })
        .collect();
    let present: Vec<bool> = (0..rows).map(|_| rng.percent(80)).collect();
    let n = present
        .iter()
        .filter(|&&p| p)
        .map(|_| base + rng.range(0, 6))
        .collect();
    let s = (0..rows)
        .map(|_| {
            let v = base + rng.range(0, 6);
            if rng.percent(5) {
                format!("v{v:02}{}", "z".repeat(300))
            } else {
                format!("v{v:02}")
            }
        })
        .collect();
    let d = (0..rows)
        .map(|_| format!("v{:02}", base + rng.range(0, 6)))
        .collect();
    let k_present: Vec<bool> = (0..rows).map(|_| rng.percent(80)).collect();
    let k = k_present
        .iter()
        .filter(|&&p| p)
        .map(|_| base + rng.range(0, 6))
        .collect();
    let h = (0..rows).map(|_| rng.range(0, 2000)).collect();
    let x = (0..rows).map(|_| average(base + rng.range(0, 6))).collect();
    let e_present: Vec<bool> = (0..rows).map(|_| rng.percent(80)).collect();
    let e = e_present
        .iter()
        .filter(|&&p| p)
        .map(|_| match rng.range(0, 1000) {
            0 => f64::NAN,
            1 => f64::INFINITY,
            _ => average(base + rng.range(0, 6)),
        })
        .collect();
    // Stripes with only false, only true, only nulls, and both.
    let b_present: Vec<bool> = (0..rows).map(|_| stripe != 2 && rng.percent(80)).collect();
    let mut booleans = |count: usize| {
        LogicalColumn::Bool(
            (0..count)
                .map(|_| stripe == 1 || (stripe > 1 && rng.percent(50)))
                .collect(),
        )
    };
    let b = booleans(b_present.iter().filter(|&&p| p).count());
    let c = booleans(rows);
    let mut draw =
        |count: usize| -> Vec<i64> { (0..count).map(|_| base + rng.range(0, 6)).collect() };
    let nulls = |value| LogicalColumn::Nullable {
        present: (0..rows).map(|row| row % 4 != 0).collect(),
        value: Box::new(value),
    };
    let present_rows = (0..rows).filter(|row| row % 4 != 0).count();
    let g = draw(present_rows)
        .into_iter()
        .enumerate()
        .map(|(row, v)| match row {
            7 if stripe == 1 => f16::NAN,
            8 if stripe == 2 => f16::INFINITY,
            9 => f16::NEG_ZERO,
            _ => f16::from_f64(v as f64),
        })
        .collect();
    let uuids = |v: Vec<i64>| -> Vec<u128> { v.into_iter().map(uuid).collect() };
    let new_types = vec![
        ("g", nulls(LogicalColumn::Primitive(ColumnData::F16(g)))),
        ("i", nulls(LogicalColumn::Uuid(uuids(draw(present_rows))))),
        (
            "j",
            LogicalColumn::Dictionary {
                dictionary: Box::new(LogicalColumn::Uuid(uuids((base..base + 6).collect()))),
                indices: draw(rows).iter().map(|v| (v - base) as u32).collect(),
            },
        ),
        ("l", LogicalColumn::Time { values: draw(rows) }),
        ("m", LogicalColumn::Duration { values: draw(rows) }),
        (
            "o",
            LogicalColumn::Decimal128 {
                values: draw(rows)
                    .iter()
                    .map(|&v| (i128::from(v) - 10) * WIDE)
                    .collect(),
            },
        ),
        (
            "p",
            LogicalColumn::Decimal256 {
                values: draw(rows)
                    .iter()
                    .map(|&v| I256::from((i128::from(v) - 10) * WIDE))
                    .collect(),
            },
        ),
    ];
    let mut columns = vec![
        (
            "b",
            LogicalColumn::Nullable {
                present: b_present,
                value: Box::new(b),
            },
        ),
        ("c", c),
        (
            "e",
            LogicalColumn::Nullable {
                present: e_present,
                value: Box::new(LogicalColumn::dict_encode_primitive(ColumnData::F64(e)).unwrap()),
            },
        ),
        ("x", LogicalColumn::Primitive(ColumnData::F64(x))),
        ("h", LogicalColumn::Primitive(ColumnData::I64(h))),
        ("f", LogicalColumn::Primitive(ColumnData::F64(f))),
        (
            "n",
            LogicalColumn::Nullable {
                present,
                value: Box::new(LogicalColumn::Primitive(ColumnData::I64(n))),
            },
        ),
        ("s", LogicalColumn::Utf8(s)),
        ("d", LogicalColumn::dict_encode_utf8(d)),
        (
            "k",
            LogicalColumn::Nullable {
                present: k_present,
                value: Box::new(LogicalColumn::dict_encode_primitive(ColumnData::I64(k)).unwrap()),
            },
        ),
    ];
    columns.extend(new_types);
    columns
}

fn write(path: &Path, seed: u64, pruning: bool) {
    let registry = CoderRegistry::default();
    let file = std::fs::File::create(path).unwrap();
    let mut w = HeliumWriter::new(file, schema(), &registry).unwrap();
    w = if pruning {
        w.with_bloom_filters(&["h"]).unwrap()
    } else {
        w.with_stats_disabled().with_filters_disabled()
    };
    let mut rng = Rng(seed);
    for stripe in 0..5 {
        if stripe > 0 {
            w.finish_stripe().unwrap();
        }
        for (name, col) in stripe_columns(&mut rng, stripe, 300) {
            w.write_column(name, col).unwrap();
        }
    }
    w.finish().unwrap();
}

fn predicate(rng: &mut Rng) -> String {
    let op = rng.pick(&["=", "<>", "<", "<=", ">", ">="]);
    let v = rng.range(-1, 24);
    let w = rng.range(-1, 24);
    let not = rng.pick(&["", "NOT "]);
    let truth = rng.pick(&["TRUE", "FALSE"]);
    let flag = rng.pick(&["b", "c"]);
    let literal = |column: &str, v: i64| match column {
        "g" => format!("arrow_cast({v}, 'Float16')"),
        "i" | "j" => format!("arrow_cast(X'{:032x}', 'FixedSizeBinary(16)')", uuid(v)),
        "l" => format!("arrow_cast(arrow_cast({v}, 'Int32'), 'Time32(Millisecond)')"),
        "m" => format!("arrow_cast({v}, 'Duration(Microsecond)')"),
        "o" => format!(
            "arrow_cast('{}.00', 'Decimal128(30, 2)')",
            (v as i128 - 10) * WIDE / 100
        ),
        _ => format!(
            "arrow_cast('{}.00', 'Decimal256(60, 2)')",
            (v as i128 - 10) * WIDE / 100
        ),
    };
    let typed = rng.pick(&["g", "i", "j", "l", "m", "o", "p"]);
    match rng.range(0, 40) {
        25..33 => format!("{typed} {op} {}", literal(typed, v)),
        33..39 => format!(
            "{typed} {not}IN ({}, {})",
            literal(typed, v),
            literal(typed, w)
        ),
        39 => format!("{} IS {not}NULL", rng.pick(&["g", "i"])),
        0 => format!("f {op} {v}.0"),
        1 => format!(
            "f {op} CAST('{}' AS DOUBLE)",
            rng.pick(&["NaN", "Infinity", "-Infinity"])
        ),
        2 => format!("f {op} {}", rng.pick(&["0.0", "-0.0"])),
        3 => format!("f {not}IN ({v}.0, CAST('Infinity' AS DOUBLE))"),
        4 => format!("n {op} {v}"),
        5 => format!("n {not}IN ({v}, {w})"),
        6 => format!("n IS {not}NULL"),
        7 => format!("s {op} 'v{:02}'", v.max(0)),
        8 => format!("s {op} 'v{:02}{}'", v.max(0), "z".repeat(300)),
        9 => format!("s {not}IN ('v{:02}', 'v{:02}')", v.max(0), w.max(0)),
        10 => format!("d {op} 'v{:02}'", v.max(0)),
        11 => format!("d {not}IN ('v{:02}', 'v{:02}')", v.max(0), w.max(0)),
        12 => format!("k {op} {v}"),
        13 => format!("k {not}IN ({v}, {w})"),
        14 => format!("h {op} {}", rng.range(0, 2000)),
        15 => format!("x {op} {:?}", average(v)),
        16 => format!("x {not}IN ({:?}, {:?})", average(v), average(w)),
        17 => format!("e {op} {:?}", average(v)),
        18 => format!("e {not}IN ({:?}, {:?})", average(v), average(w)),
        19 => format!("e IS {not}NULL"),
        20 => format!("{not}{flag}"),
        21 => format!("{flag} {op} {truth}"),
        22 => format!("{flag} IS {not}{truth}"),
        23 => format!("b IS {not}NULL"),
        _ => format!("h {not}IN ({}, {})", rng.range(0, 2000), rng.range(0, 2000)),
    }
}

async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for b in &batches {
        for row in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, row).unwrap())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out.sort();
    out
}

#[test]
fn pruned_and_unpruned_queries_agree() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new().unwrap();
    for seed in 0..8 {
        let (pruned, full) = (dir.path().join("pruned.he"), dir.path().join("full.he"));
        write(&pruned, seed, true);
        write(&full, seed, false);
        let ctx = SessionContext::new();
        for (name, path) in [("pruned", &pruned), ("full_scan", &full)] {
            let table = HeliumTableProvider::try_new(path).unwrap();
            ctx.register_table(name, Arc::new(table)).unwrap();
        }

        let mut rng = Rng(1000 + seed);
        let mut queries: Vec<String> = (0..60)
            .map(|_| {
                let (a, b) = (predicate(&mut rng), predicate(&mut rng));
                let filter = match rng.range(0, 4) {
                    0 => format!("{a} AND {b}"),
                    1 => format!("{a} OR {b}"),
                    _ => a,
                };
                format!("SELECT * FROM t WHERE {filter}")
            })
            .collect();
        queries.push(
            "SELECT min(f), max(f), min(x), max(x), min(n), max(n), min(s), max(s) FROM t".into(),
        );
        queries.push("SELECT count(*), count(n), count(k), count(e), min(e), max(e) FROM t".into());
        queries
            .push("SELECT min(g), max(g), count(g), min(l), max(l), min(m), max(m) FROM t".into());
        queries.push("SELECT min(o), max(o), min(p), max(p), count(i) FROM t".into());
        queries.push("SELECT min(b), max(b), count(b), min(c), max(c) FROM t".into());

        for query in &queries {
            let on = |table: &str| query.replace("FROM t", &format!("FROM {table}"));
            let (with, without) = runtime.block_on(async {
                (
                    rows(&ctx, &on("pruned")).await,
                    rows(&ctx, &on("full_scan")).await,
                )
            });
            assert_eq!(with, without, "seed {seed}: {query}");
        }
    }
}
