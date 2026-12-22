# Performance

Measured with `helium-columnar` **0.1.0**. Sizes are exact and reproducible; times are
for the machine below and vary by about 10 %. The commands that produce the numbers are
next to them.

> **In short**: on the 11 files of the DoNext 5G/4G measurements, optimized Helium files
> are 34 to 85 % smaller than Parquet with zstd (median 52 %), 32 to 75 % smaller than
> ORC, 53 to 83 % smaller than Avro with zstd, and smaller than Vortex `compact` on
> every file (median 18.1 %). The default encodings come close: the optimizer saves
> another 1 to 20 % (median 4 %). On ClickBench web analytics the lead over Parquet
> is 23 %.

## Test environment

| Item | Value |
|---|---|
| CPU | Apple M1 Max (aarch64) |
| OS | macOS 27.2 |
| Rust | rustc 1.96.0 |
| Build | `--release`, `cargo` default LTO settings |
| Dataset | ClickBench `hits_1.parquet`, 1 M rows × 105 flat columns |
| `helium` features | `cli,datafusion` |

For Linux numbers, use `/usr/bin/time -v` instead of `/usr/bin/time -l` and substitute `time` itself for shell wall-clock.

## Get the dataset

```bash
# Easiest: fetch hits_1.parquet (+ convert to hits_1.he) via the helper.
scripts/fetch-fixtures.sh

# Or download ClickBench's hits_1.parquet directly (~175 MB, 1M rows × 105 cols):
curl -O https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_1.parquet
# Or use any Parquet file with predominantly flat columns; substitute the path
# below as needed.
```

## 1. Compression ratios — Helium vs Parquet vs pure zstd / lz4

```bash
# Default 10k rows:
HELIUM_PARQUET_PATH=hits_1.parquet \
  cargo test --test format_comparison_report --release --all-features -- --nocapture

# Full or representative scale via env override (100k rows ≈ 1 min):
HELIUM_REPORT_MAX_ROWS=100000 HELIUM_PARQUET_PATH=hits_1.parquet \
  cargo test --test format_comparison_report --release --all-features -- --nocapture
# Persists to target/format-comparison.md.
```

At 100,000 rows × 105 columns. The report itself shows units of 2^20 bytes:

| Format / Configuration | MB | vs csv | vs parquet/snappy |
|---|---:|---:|---:|
| **helium optimized** | **7.49** | 12.7 × | **1.70 ×** |
| helium default | 7.55 | 12.6 × | 1.69 × |
| helium optimized (10k-row stripes) | 7.96 | 12.0 × | 1.60 × |
| helium default (10k-row stripes) | 8.02 | 11.9 × | 1.59 × |
| zstd-3 on the raw bytes of the columns | 8.27 | 11.5 × | 1.54 × |
| parquet (zstd-3) | 9.69 | 9.8 × | 1.32 × |
| helium optimized (lz4 instead of zstd) | 10.44 | 9.1 × | 1.22 × |
| parquet (lz4_raw) | 12.34 | 7.7 × | 1.03 × |
| lz4 on the raw bytes of the columns | 12.43 | 7.7 × | 1.02 × |
| parquet (snappy) | 12.74 | 7.5 × | 1.00 × |
| csv.zst (zstd-3) | 13.09 | 7.3 × | 0.97 × |
| ndjson.zst (zstd-3) | 15.16 | 6.3 × | 0.84 × |
| avro (deflate) | 15.90 | 6.0 × | 0.80 × |
| csv | 95.28 | 1.0 × | 0.13 × |
| ndjson | 249.78 | 0.4 × | 0.05 × |

- Helium is 23 % smaller than Parquet with zstd, and 9 % smaller than zstd on the raw
  bytes. With 10,000 rows it is 19 % smaller than Parquet (768 KB and 954 KB).
- The optimizer saves less than 1 % here: the default encodings already suit most of
  these columns.
- Stripes of 10,000 rows cost 6 %. In return, queries can skip stripes.
- lz4 instead of zstd makes the files 39 % larger.
- In catalog mode a file is about 1 KB smaller, because the schema is stored elsewhere.

## 1.5 DoNext 5G/4G — vs csv.zst, Avro, Parquet and ORC

**DoNext** (TU Dortmund, doi:10.17877/TUDODATA-2026-T6MYPO, CC BY 4.0) holds 5G/4G
measurements as semicolon-separated CSV. "Avro + zstd" models how such reports are
commonly stored: Avro without compression, then zstd-3 over the file. Parquet and ORC
are written by pyarrow with zstd, all rows in one row group. The first 100,000 rows of
each file (or all, if it has fewer), sizes in MB:

| file | raw csv | csv.zst | avro + zstd | parquet | orc | helium default | helium optimized | smaller than parquet |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| H-Bahn/cell_data | 19.70 | 4.18 | 5.07 | 3.34 | 3.78 | 1.65 | **1.61** | 52% |
| H-Bahn/datarate_data | 22.42 | 6.32 | 7.31 | 5.18 | 5.01 | 3.48 | **3.42** | 34% |
| H-Bahn/iperf_data | 22.26 | 6.33 | 7.32 | 5.22 | 5.04 | 3.49 | **3.44** | 34% |
| H-Bahn/latency_data | 23.74 | 2.17 | 2.45 | 1.80 | 2.16 | 1.07 | **0.99** | 45% |
| H-Bahn/neighboring_data | 11.84 | 2.84 | 4.06 | 3.69 | 3.55 | 1.33 | **1.31** | 64% |
| Mobile/cell_data | 18.47 | 3.31 | 4.08 | 3.42 | 2.85 | 1.10 | **1.05** | 69% |
| Mobile/iperf_data | 28.75 | 7.70 | 8.71 | 6.40 | 6.88 | 3.84 | **3.39** | 47% |
| Mobile/latency_data | 23.58 | 3.19 | 3.77 | 3.42 | 3.09 | 1.78 | **1.43** | 58% |
| Mobile/neighboring_data | 12.46 | 1.61 | 1.97 | 1.93 | 1.64 | 0.71 | **0.67** | 65% |
| static/cell_data | 19.62 | 0.86 | 0.62 | 0.72 | 0.42 | 0.12 | **0.11** | 85% |
| static/latency_data | 25.69 | 2.78 | 3.01 | 2.35 | 2.06 | 1.34 | **1.31** | 44% |

- Optimized Helium is the smallest on all 11 files: 46 to 88 % smaller than
  `csv.zst`, 53 to 83 % than Avro + zstd, 34 to 85 % than Parquet, 32 to
  75 % than ORC.
- Most of the difference comes from floating-point columns (see §1.6).
- The two throughput tables (`datarate`, `iperf` of `H-Bahn`) are larger here than in
  §1.6, because the CLI keeps the times in CSV files as text.
- Parquet and Helium use zstd level 3. pyarrow does not let ORC's level be set.

```bash
cargo build --release --features cli
pip install pyarrow fastavro
scripts/donext_benchmark_all.sh /path/to/DoNext 100000          # csv.zst and Avro
python3 scripts/donext_format_comparison.py /path/to/DoNext 100000   # Parquet and ORC
```

## 1.6 DoNext — vs Vortex

[Vortex](https://github.com/vortex-data/vortex) is the closest competitor on
file size: its `compact` profile, like Helium, uses pcodec for numbers and zstd
for text. Measured with `vortex-data` 0.98.0, 100 k rows
per Helium stripe and Parquet row group. All formats get the same Arrow table,
and every file is read back and compared with it.

**Helium is smaller on all 11 files.** First 100 k rows of each file, sizes
in MB:

| file | parquet zstd-3 | vortex default | vortex compact | helium default | helium optimized | optimized vs compact |
|---|---:|---:|---:|---:|---:|---:|
| H-Bahn/cell_data | 3.339 | 2.929 | 1.780 | 1.656 | 1.608 | +9.7% |
| H-Bahn/datarate_data | 5.184 | 4.409 | 2.964 | 2.816 | 2.755 | +7.1% |
| H-Bahn/iperf_data | 5.220 | 4.505 | 2.965 | 2.820 | 2.772 | +6.5% |
| H-Bahn/latency_data | 1.795 | 2.119 | 1.580 | 1.028 | 0.987 | +37.5% |
| H-Bahn/neighboring_data | 3.692 | 2.718 | 1.599 | 1.326 | 1.310 | +18.1% |
| Mobile/cell_data | 3.419 | 2.686 | 1.377 | 1.098 | 1.055 | +23.4% |
| Mobile/iperf_data | 6.404 | 6.145 | 4.136 | 3.845 | 3.386 | +18.1% |
| Mobile/latency_data | 3.419 | 4.080 | 1.948 | 1.781 | 1.434 | +26.4% |
| Mobile/neighboring_data | 1.935 | 3.253 | 1.047 | 0.707 | 0.675 | +35.5% |
| static/cell_data | 0.716 | 0.776 | 0.156 | 0.119 | 0.105 | +32.4% |
| static/latency_data | 2.350 | 2.136 | 1.050 | 0.987 | 0.959 | +8.6% |

Median +18.1 %. With the first 1 M rows of each file the median is +19.0 % (range
+6.5 % to +32.2 %).

Most of the lead comes from floating-point columns. Loggers print numbers as decimal
text, often with six significant digits, and `decimal_float` stores those digits
instead of the binary fraction. Averages repeat, so they go into dictionaries.

**Measurement Reports** (nested): 500,000 serving-cell rows from `Mobile`, each
with the list of neighbour cells from the same scan (413,546 in total):

| format | MB | vs vortex compact | write CPU s | read CPU s | read wall s |
|---|---:|---:|---:|---:|---:|
| avro + zstd-3 | 23.79 | +162.1% |  |  |  |
| parquet zstd-3 | 20.70 | +128.0% | 0.59 | 0.13 | 0.03 |
| vortex default | 17.49 | +92.6% | 0.63 | 0.10 | 0.01 |
| vortex compact | 9.08 | +0.0% | 0.86 | 0.14 | 0.02 |
| helium default | 7.04 | -22.4% | 0.86 | 0.26 | 0.26 |
| helium optimized | 6.86 | -24.4% | 0.99 | 0.19 | 0.19 |

"Avro + zstd-3" is how such reports are commonly stored; Helium needs 71 % less
space. Vortex reads with several threads, Helium with one, so compare the CPU
time for the work done and the wall time for the wait.

**Writing.** Wall time / CPU time in seconds, with the same number of threads for
both formats, first 1 M rows of each file and 500,000 rows of the nested table:

| table | MB in memory | threads | vortex default | vortex compact | helium default | helium, schema given | helium optimized |
|---|---:|---:|---:|---:|---:|---:|---:|
| H-Bahn/cell | 138 | 1 | 0.12 / 0.38 | 0.58 / 0.59 | 0.64 / 0.64 | 0.42 / 0.42 | 0.83 / 0.83 |
| H-Bahn/cell | 138 | 8 | 0.11 / 0.47 | 0.17 / 0.71 | 0.11 / 0.72 | 0.07 / 0.47 | 0.15 / 0.94 |
| Mobile/cell | 261 | 1 | 0.36 / 0.63 | 0.91 / 0.93 | 1.21 / 1.21 | 0.79 / 0.79 | 1.15 / 1.15 |
| Mobile/cell | 261 | 8 | 0.20 / 0.77 | 0.27 / 1.12 | 0.22 / 1.35 | 0.16 / 0.89 | 0.24 / 1.30 |
| Mobile/iperf | 97 | 1 | 0.12 / 0.29 | 0.42 / 0.43 | 0.56 / 0.55 | 0.34 / 0.33 | 1.00 / 0.99 |
| Mobile/iperf | 97 | 8 | 0.09 / 0.36 | 0.12 / 0.52 | 0.10 / 0.62 | 0.06 / 0.38 | 0.20 / 1.10 |
| Mobile/latency | 377 | 1 | 0.82 / 0.99 | 1.40 / 1.43 | 1.85 / 1.84 | 1.10 / 1.10 | 1.76 / 1.75 |
| Mobile/latency | 377 | 8 | 0.29 / 1.18 | 0.40 / 1.73 | 0.32 / 2.04 | 0.21 / 1.23 | 0.33 / 1.97 |
| measurement reports | 162 | 1 | 0.15 / 0.45 | 0.63 / 0.65 | 0.74 / 0.74 | 0.48 / 0.48 | 0.88 / 0.87 |
| measurement reports | 162 | 8 | 0.15 / 0.56 | 0.19 / 0.80 | 0.23 / 0.82 | 0.15 / 0.53 | 0.27 / 0.94 |

- With 8 threads, optimized Helium takes 0.8 to 1.7 times as long as Vortex
  `compact`; with one thread, 1.3 to 2.4 times.
- The optimizer costs most of that. `write_table` measures encodings on 100,000 rows
  spread over the table. For many files of the same kind, choose the encodings once
  with `pyhelium.optimize_schema` and pass them as `schema`: writing then takes less
  time than with Vortex `compact`.
- Measuring on a sample changes the size of the files by −1.6 % to +1.4 %. It can
  also change how fast they read: at worst 35 % slower (`Mobile/latency`, whose file
  is 1.6 % smaller).
- Vortex `default` uses more than one thread even when limited to one.

**Many small files**, average bytes per file, each written with default options. The same nested table is cut into
files of the given number of rows. The last three columns keep the schema outside
the file:

| rows per file | avro + zstd-3 | parquet zstd-3 | vortex compact | helium | avro records + zstd-3 | vortex compact, no schema | helium, shared schema |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 6,261 | 19,199 | 25,407 | 9,577 | 5,752 | 24,343 | 8,825 |
| 1,000 | 59,741 | 65,574 | 45,110 | 25,181 | 59,214 | 44,046 | 24,429 |
| 10,000 | 524,094 | 475,782 | 208,371 | 156,239 | 523,550 | 207,307 | 155,487 |
| 100,000 | 4,745,424 | 4,036,805 | 1,735,336 | 1,319,704 | 4,743,313 | 1,734,272 | 1,318,952 |

- With 100,000 rows per file Helium is 24 % smaller than Vortex, with 1,000 rows
  44 %, with 100 rows 62 %. The growing difference is per-file overhead.
- The encodings here were chosen on a sample of 100,000 rows. For small files, give
  `optimize-schema` a sample of about the size of one file: dictionaries that pay off
  in a large file cost space in a small one. With a sample of 100 rows, files of 100
  rows are 10 % smaller; with a sample of 1,000 rows, files of 1,000 rows are 3 %
  smaller.
- Keeping the schema outside saves only about 750 bytes per file, because the
  embedded schema is compressed. It is also not unique to Helium: Vortex can leave
  its schema out too (`exclude_dtype` in Rust). Its Python package cannot, so that
  column subtracts the size of the schema from the file.
- With 100 rows per file, Avro + zstd is smaller than every columnar format.

Reproduce (`speed` takes about a minute and a half, the others less than a minute):
```bash
cargo build --release --features cli
pip install pyarrow numpy fastavro vortex-data maturin
(cd python && maturin develop --release)
python3 scripts/vortex_comparison.py flat   /path/to/DoNext
python3 scripts/vortex_comparison.py nested /path/to/DoNext
python3 scripts/vortex_comparison.py small  /path/to/DoNext
python3 scripts/vortex_comparison.py speed  /path/to/DoNext
```

## 2. SQL query latency — DataFusion via `helium sql`

Build a file with 100 stripes once:

```bash
cargo run --release --features cli -- \
  convert hits_1.parquet -o /tmp/hits_1_ms.he --stripe-rows 10000
# 100 stripes × 10k rows. 1.7 s wall-clock; peak RSS ~180 MB
# (vs ~2.6 GB without --stripe-rows due to in-memory load).
```

All queries below run with:

```bash
cargo run --release --features cli,datafusion -- sql "<QUERY>" /tmp/hits_1_ms.he
```

Wall time of the whole command, after one warm-up run:

| Query | 100 stripes | 1 stripe | What it reads |
|---|---:|---:|---|
| `SELECT count(*) FROM hits_1_ms` | 0.04 s | 0.01 s | metadata only — `Statistics::num_rows` constant-folded by DataFusion |
| `SELECT max(EventTime), min(EventTime) FROM hits_1_ms` | 0.04 s | 0.01 s | metadata only — `ColumnStatistics::{min,max}_value` constant-folded |
| `SELECT WatchID, EventTime FROM hits_1_ms LIMIT 5` | 0.04 s | 0.03 s | reads only the projected columns |
| `SELECT count(*) FROM hits_1_ms WHERE EventTime > 9999999999` | 0.04 s | 0.01 s | all stripes pruned by min/max — body bytes never read |
| `SELECT count(*) FROM hits_1_ms WHERE EventTime > 1373893800` | 0.04 s | 0.02 s | matches ~22 % of rows; reads only EventTime (column pruning) |
| `SELECT count(*) FROM hits_1_ms WHERE RegionID = 9999999` | 0.04 s | 0.01 s | impossible value, all stripes pruned |
| `SELECT count(*) FROM hits_1_ms WHERE RegionID = 229` | 0.04 s | 0.03 s | matches ~20 % of rows; no stripe can be skipped |
| `SELECT URL, Title FROM hits_1_ms WHERE WatchID = <one row>` | 0.12 s | 0.40 s | every stripe's range covers the value, so all are read |
| same, written with `--bloom WatchID,UserID,URLHash` | 0.04 s | — | reads the one stripe that holds the value |

Takeaways:
- **`COUNT(*)` / `MIN` / `MAX` are O(1)** — they read footer bytes only. No data scan.
- **Range pushdown works** — `WHERE EventTime > X` stripes whose `[min, max]` doesn't intersect get skipped.
- **Bloom filters pay off for lookups by a value with many distinct ones.** The three above add 2.3 MB to a 102.2 MB file. They are off by default, because on well-compressed columns they can be larger than the data.
- Opening the 100-stripe file parses a 0.5 MB footer, which is most of the 0.04 s.

## 3. Memory profile — `convert` with chunked I/O

```bash
# Streaming (--stripe-rows N triggers chunked load + write):
/usr/bin/time -l cargo run --release --features cli -- \
  convert hits_1.parquet -o /tmp/hits_1.he --stripe-rows 10000

# Look for "maximum resident set size" line.
```

| Mode | Peak RSS | Wall-clock |
|---|---:|---:|
| **`--stripe-rows 10000` (streaming)** | **~180 MB** | 1.7 s |
| `--stripe-rows 0` (default; in-memory) | ~2.6 GB | 1.7 s |

**14 × less memory.**

What that means for large files:
- With streaming, memory depends on the rows per stripe and not on the file. Only the
  footer grows, by about 5 KB per stripe with 105 columns.
- Without streaming, all rows must fit in memory, here about 15 times the size of the
  Parquet file. JSON files that are one large array are always read as a whole.

## 4. Standalone codec API

```rust
use helium::{ColumnData, compress, decompress};

let ts: Vec<i64> = (0..10_000)
    .map(|i| 1_700_000_000_000_000i64 + i * 10_000_000)
    .collect();
let raw_bytes = ts.len() * 8;                // 80,000 bytes
let encoded   = compress(ColumnData::I64(ts.clone())).unwrap();
let decoded   = decompress(&encoded).unwrap();

assert_eq!(decoded, ColumnData::I64(ts));
println!("{} → {}  ({:.0}× compression)",
         raw_bytes, encoded.len(),
         raw_bytes as f64 / encoded.len() as f64);
```

Sizes with the default pipelines, 10,000 values of 8 bytes (80,000 bytes) each:

| Values | Pipeline | Compressed | Ratio |
|---|---|---:|---:|
| timestamps at equal intervals (i64) | `pcodec` | 73 bytes | 1,096 × |
| timestamps every second, up to 1 s late (i64) | `pcodec` | ~3.9 KB | ~20 × |
| measurements with two decimals, 300 different ones in random order (f64) | `decimal_float` | ~10.4 KB | ~7.7 × |
| random u64 | `pcodec` | ~80 KB | 1 × |

## 5. File-format overhead reference

For a 1 M-row × 105-column `.he` file with default writer settings:

| Component | Size | % of file | Notes |
|---|---:|---:|---|
| Schema header (zstd-compressed JSON) | 1.1 KB | < 0.01 % | `SCHEMA_ZSTD_LEVEL = 3` |
| Body (encoded column data) | ~95 MB | > 99 % | Per-column pipeline output |
| Footer (zstd-compressed JSON) | 16 KB single-stripe / 0.5 MB at 100 stripes | < 0.6 % | Per-stripe per-column index entries, min/max and small sets of distinct values |
| Per-stripe min/max stats | included in footer | — | ~3 bytes per leaf after zstd |
| Per-stripe distinct values | included in footer | — | At most 256 values and 8 KB of text per column per stripe |
| Bloom filters | 0 by default | — | Opt-in per column; ~1.2 bytes per distinct value per stripe, outside the footer |

On `hits_1.he` with `--stripe-rows 10000`:
- `helium stats hits_1_ms.he` takes ~30 ms: sizes, minima and maxima come from the footer. Only files without statistics are read completely.

## 6. Reproducing this document

All commands in one place:

```bash
# 0. Real-data DoNext benchmark — after downloading the dataset:
scripts/donext_benchmark_all.sh /path/to/DoNext 100000      # full per-file matrix
python3 scripts/donext_format_comparison.py /path/to/DoNext 100000   # Parquet, ORC
python3 scripts/vortex_comparison.py flat /path/to/DoNext            # also: nested, small, speed

# 1. Compression numbers (writes target/format-comparison.md):
HELIUM_PARQUET_PATH=hits_1.parquet \
  cargo test --test format_comparison_report --release --all-features -- --nocapture

# 2. Build the multi-stripe fixture once:
cargo run --release --features cli -- convert hits_1.parquet \
  -o /tmp/hits_1_ms.he --stripe-rows 10000

# 3. SQL latencies (run each twice; second is steady-state):
for q in \
  'SELECT count(*) FROM hits_1_ms' \
  'SELECT max(EventTime), min(EventTime) FROM hits_1_ms' \
  'SELECT count(*) FROM hits_1_ms WHERE EventTime > 9999999999' \
  'SELECT count(*) FROM hits_1_ms WHERE EventTime > 1373893800' \
  'SELECT count(*) FROM hits_1_ms WHERE RegionID = 9999999' \
  'SELECT count(*) FROM hits_1_ms WHERE RegionID = 229'
do
  echo "=== $q ==="
  time cargo run --release --features cli,datafusion -- sql "$q" /tmp/hits_1_ms.he
done

# 4. Memory profile (streaming convert):
/usr/bin/time -l cargo run --release --features cli -- \
  convert hits_1.parquet -o /tmp/hits_1_streamed.he --stripe-rows 10000
# Linux: /usr/bin/time -v
```

## 7. Known limitations / where helium is slow

Honest accounting of where the current implementation underperforms:

- **Opening a many-stripe file**: the footer is one JSON document that must be parsed in full, about 25 ms for 100 stripes × 105 columns. This is the floor for every query on such a file.
- **All coders are scalar.** SIMD bit-packing (the TurboPFor family) is not implemented; for encode/decode-throughput-bound workloads expect a 1–2 order-of-magnitude headroom unrealized.
- **No external storage backend.** Local filesystem only; `object_store` (S3 / GCS) is a follow-up.

Planned improvements for all of the above are tracked in [`ROADMAP.md`](ROADMAP.md). None are currently a blocker for the demonstrated use cases (analytical query workloads on fits-in-memory-or-streaming Parquet conversion).
