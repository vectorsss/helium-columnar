#!/usr/bin/env python3
"""Compare Helium with Vortex, Parquet and Avro on the DoNext 5G/4G data.

Vortex's `compact` profile uses the same building blocks as Helium (pcodec for
numbers, zstd for text), so it is the closest competitor on file size.

Four parts, each run on its own:

  flat     every DoNext CSV as one flat table
  nested   serving-cell rows, each with the list of neighbour cells measured in
           the same scan: the shape of a Measurement Report
  small    the nested table cut into many small files, with the schema stored in
           each file and with the schema kept outside
  speed    write times with the same number of threads for both formats

Every format gets the same Arrow table (`small` hands it to the helium CLI as
NDJSON, because only the CLI writes files with an external schema). Every
columnar file is read back and compared with its input; a difference stops the
script.

Usage:
  scripts/vortex_comparison.py flat   <DoNext-dir> [rows_per_file=100000]
  scripts/vortex_comparison.py nested <DoNext-dir> [rows=500000]
  scripts/vortex_comparison.py small  <DoNext-dir>
  scripts/vortex_comparison.py speed  <DoNext-dir> [rows_per_file=1000000]

Requires: pip install pyarrow numpy fastavro vortex-data, plus pyhelium built
from python/ in this repository. `small` also needs the helium CLI (cargo build
--release --features cli, or HELIUM_BIN).
"""
import concurrent.futures
import glob
import io
import json
import multiprocessing
import os
import subprocess
import sys
import tempfile
import time

import fastavro
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pyhelium
import vortex
import vortex.io
from vortex._lib.runtime import set_worker_threads

HELIUM = os.environ.get(
    "HELIUM_BIN",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "target", "release", "helium"),
)
STRIPE_ROWS = 100_000  # Helium stripe and Parquet row group
ZSTD = pa.Codec("zstd", compression_level=3)
SCAN_KEYS = ["device", "week_of_year", "day_of_week", "timestamp_day", "latitude", "longitude"]


# --- input ------------------------------------------------------------------

def read_csv(path, rows=None):
    """Read a DoNext CSV. Columns without any value become text columns."""
    if rows is None:
        source = path
    else:
        with open(path, "rb") as f:
            lines = [line for _, line in zip(range(rows + 1), f)]
        source = io.BytesIO(b"".join(lines))
    table = pacsv.read_csv(source, parse_options=pacsv.ParseOptions(delimiter=";"))
    columns = [c.cast(pa.string()) if pa.types.is_null(c.type) else c for c in table.columns]
    return pa.table(columns, names=table.column_names).combine_chunks()


def measurement_reports(root, rows=None):
    """Mobile/cell_data with the neighbours of the same scan as a list column.

    The neighbour table repeats device, time and position on every row; those
    are the join keys and are stored once, on the serving-cell row. When several
    serving-cell rows share a scan, the first one gets the neighbours.
    """
    cell = read_csv(os.path.join(root, "Mobile", "cell_data.csv"))
    near = read_csv(os.path.join(root, "Mobile", "neighboring_data.csv"))
    cell_rows = cell.select(SCAN_KEYS).append_column("cell_row", pa.array(np.arange(cell.num_rows)))
    first = cell_rows.group_by(SCAN_KEYS).aggregate([("cell_row", "min")])
    near_rows = near.select(SCAN_KEYS).append_column("near_row", pa.array(np.arange(near.num_rows)))
    pairs = near_rows.join(first, SCAN_KEYS, join_type="inner").select(["cell_row_min", "near_row"])
    pairs = pairs.sort_by([("cell_row_min", "ascending"), ("near_row", "ascending")])
    counts = np.bincount(pairs["cell_row_min"].to_numpy(), minlength=cell.num_rows)
    offsets = pa.array(np.concatenate([[0], np.cumsum(counts)]).astype(np.int32))

    names = [n for n in near.column_names if n.endswith("_neighboring")]
    values = near.select(names).take(pairs["near_row"]).combine_chunks()
    items = pa.StructArray.from_arrays(
        [values[n].combine_chunks() for n in names],
        [n.removesuffix("_neighboring") for n in names],
    )
    table = cell.append_column("neighbors", pa.ListArray.from_arrays(offsets, items))
    if rows is not None:
        table = table.slice(0, rows)
    # Rebuild the arrays so that no format sees the rows cut off above.
    return pa.concat_tables([table]).take(pa.array(np.arange(table.num_rows))).combine_chunks()


# --- checks -----------------------------------------------------------------

def one_array(column):
    column = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    if isinstance(column, pa.ChunkedArray):
        column = pa.concat_arrays(column.chunks)
    return column


def same(a, b):
    """Whether two Arrow arrays hold the same values, whatever their exact types."""
    if len(a) != len(b) or a.null_count != b.null_count:
        return False
    if pa.types.is_list(a.type) or pa.types.is_large_list(a.type):
        lengths = pc.list_value_length(a).cast(pa.int64()), pc.list_value_length(b).cast(pa.int64())
        return lengths[0].equals(lengths[1]) and same(a.flatten(), b.flatten())
    if pa.types.is_struct(a.type):
        return all(same(a.field(f.name), b.field(f.name)) for f in a.type)
    return a.equals(b if b.type == a.type else b.cast(a.type))


def check(label, table, back):
    bad = [n for n in table.column_names if not same(one_array(table[n]), one_array(back[n]))]
    if table.num_rows != back.num_rows or bad:
        sys.exit(f"{label}: read back different data in columns {bad}")


# --- formats ----------------------------------------------------------------

def avro_field_type(t):
    if pa.types.is_list(t):
        return {"type": "array", "items": avro_record("neighbor", t.value_type)}
    base = "double" if pa.types.is_floating(t) else "long" if pa.types.is_integer(t) else "string"
    return ["null", base]


def avro_record(name, fields):
    return {
        "type": "record",
        "name": name,
        "fields": [{"name": f.name, "type": avro_field_type(f.type)} for f in fields],
    }


def avro_schema(table):
    return fastavro.parse_schema(avro_record("row", table.schema))


def avro_file(table, schema):
    """An Avro container file, compressed as a whole with zstd level 3."""
    out = io.BytesIO()
    fastavro.writer(out, schema, table.to_pylist(), codec="null", sync_interval=1 << 20)
    return len(ZSTD.compress(out.getvalue(), asbytes=True))


def avro_records(table, schema):
    """Bare Avro records without a schema, as used with a schema registry, plus zstd."""
    out = io.BytesIO()
    for row in table.to_pylist():
        fastavro.schemaless_writer(out, schema, row)
    return len(ZSTD.compress(out.getvalue(), asbytes=True))


def write_parquet(table, path):
    pq.write_table(table, path, compression="zstd", compression_level=3, row_group_size=STRIPE_ROWS)


def write_vortex(profile):
    options = getattr(vortex.io.VortexWriteOptions, profile)
    return lambda table, path: options().write(table, path)


def without_booleans(table):
    """Helium has no boolean type and stores 0 and 1."""
    fields = [f.with_type(pa.uint8()) if pa.types.is_boolean(f.type) else f for f in table.schema]
    return table.cast(pa.schema(fields))


def write_helium(optimize, **options):
    return lambda table, path: pyhelium.write_table(
        path, without_booleans(table), optimize=optimize, stripe_rows=STRIPE_ROWS, **options)


def read_vortex(path):
    return vortex.open(path).to_arrow().read_all()


FORMATS = {
    "parquet zstd-3": (write_parquet, pq.read_table),
    "vortex default": (write_vortex("default"), read_vortex),
    "vortex compact": (write_vortex("compact"), read_vortex),
    "helium default": (write_helium(False), pyhelium.read_table),
    "helium optimized": (write_helium(True), pyhelium.read_table),
}


def vortex_schema_bytes(path):
    """Size of the schema stored in a Vortex file.

    Vortex can leave the schema out (`exclude_dtype` in Rust), but its Python
    package has no switch for it, so the size is taken from the file's trailer:
    a FlatBuffers table whose first field locates the schema.
    """
    with open(path, "rb") as f:
        data = f.read()
    assert data[-4:] == b"VTXF"
    number = lambda buf, at, size: int.from_bytes(buf[at:at + size], "little")
    length = number(data, len(data) - 6, 2)
    post = data[len(data) - 8 - length:len(data) - 8]

    def field(table, index):
        vtable = table - int.from_bytes(post[table:table + 4], "little", signed=True)
        slot = 4 + 2 * index
        offset = number(post, vtable + slot, 2) if slot < number(post, vtable, 2) else 0
        return table + offset if offset else None

    entry = field(number(post, 0, 4), 0)
    segment = entry + number(post, entry, 4)
    return number(post, field(segment, 1), 4)


# --- parts ------------------------------------------------------------------

def flat_file(job):
    root, path, rows = job
    table = read_csv(path, rows)
    sizes = {}
    with tempfile.TemporaryDirectory(prefix="vortex_cmp_") as work:
        for name, (write, read) in FORMATS.items():
            out = os.path.join(work, "file")
            write(table, out)
            check(f"{path}: {name}", table, read(out))
            sizes[name] = os.path.getsize(out)
    return os.path.relpath(path, root).removesuffix(".csv"), table.num_rows, sizes


def percent_smaller(size, other):
    return (other - size) / other * 100


def flat(root, rows):
    paths = sorted(glob.glob(os.path.join(root, "*", "*_data.csv")))
    print(f"### Flat tables: first {rows:,} rows of each file, sizes in MB\n")
    print("| file | " + " | ".join(FORMATS) + " | optimized vs compact |")
    print("|---|" + "---:|" * (len(FORMATS) + 1))
    gains = []
    with concurrent.futures.ProcessPoolExecutor(4) as pool:
        for name, _, sizes in pool.map(flat_file, [(root, p, rows) for p in paths]):
            gain = percent_smaller(sizes["helium optimized"], sizes["vortex compact"])
            gains.append(gain)
            cells = " | ".join(f"{s / 1e6:.3f}" for s in sizes.values())
            print(f"| {name} | {cells} | {gain:+.1f}% |", flush=True)
    print(f"\nHelium optimized against Vortex compact: median {np.median(gains):+.1f}%, "
          f"range {min(gains):+.1f}% to {max(gains):+.1f}% (positive = Helium is smaller)")


def timed(action):
    wall, cpu = time.perf_counter(), time.process_time()
    result = action()
    return result, time.perf_counter() - wall, time.process_time() - cpu


def nested(root, rows):
    table = measurement_reports(root, rows)
    with_near = pc.sum(pc.greater(pc.list_value_length(table["neighbors"]), 0)).as_py()
    neighbours = pc.sum(pc.list_value_length(table["neighbors"])).as_py()
    print(f"### Measurement reports: {table.num_rows:,} rows, {with_near:,} with neighbours, "
          f"{neighbours:,} neighbours\n")
    print("| format | MB | vs vortex compact | write CPU s | read CPU s | read wall s |")
    print("|---|---:|---:|---:|---:|---:|")
    results = []
    with tempfile.TemporaryDirectory(prefix="vortex_cmp_") as work:
        for name, (write, read) in FORMATS.items():
            out = os.path.join(work, "file")
            _, _, write_cpu = timed(lambda: write(table, out))
            reads = []
            for _ in range(3):
                back, wall, cpu = timed(lambda: read(out))
                reads.append((cpu, wall))
            check(name, table, back)
            results.append((name, os.path.getsize(out), write_cpu, *min(reads)))
    results.insert(0, ("avro + zstd-3", avro_file(table, avro_schema(table)), None, None, None))
    compact = next(r[1] for r in results if r[0] == "vortex compact")
    for name, size, *times in results:
        cells = " | ".join("" if t is None else f"{t:.2f}" for t in times)
        print(f"| {name} | {size / 1e6:.2f} | {(size - compact) / compact * 100:+.1f}% | {cells} |")


def cli(*args):
    result = subprocess.run([HELIUM, *args], capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"helium {' '.join(args)}: {result.stderr}")


def write_ndjson(rows, path):
    with open(path, "w") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")


def empty_report(table):
    """A row without any value. It makes every field of the inferred schema
    optional, as in the Avro schema, so that the schema fits later files too."""
    row = dict.fromkeys(table.column_names)
    row["neighbors"] = [dict.fromkeys(f.name for f in table.schema.field("neighbors").type.value_type)]
    return row


def small(root):
    """Average file size at several file sizes. The schema and its encodings come
    from the first 100k rows; the files are cut from the rows after those."""
    sample_rows = 100_000
    plan = [(100, 20), (1_000, 20), (10_000, 10), (100_000, 2)]
    table = measurement_reports(root, sample_rows + max(rows * count for rows, count in plan))
    schema = avro_schema(table)
    print("### Many small files: average bytes per file\n")
    names = ["avro + zstd-3", "parquet zstd-3", "vortex compact", "helium",
             "avro records + zstd-3", "vortex compact, no schema", "helium, shared schema"]
    print("| rows per file | " + " | ".join(names) + " |")
    print("|---:|" + "---:|" * len(names))
    with tempfile.TemporaryDirectory(prefix="vortex_cmp_") as work:
        at = lambda name: os.path.join(work, name)
        write_ndjson(table.slice(0, sample_rows).to_pylist() + [empty_report(table)], at("sample.json"))
        cli("optimize-schema", at("sample.json"), "--out", at("schema.json"))
        for rows, count in plan:
            total = dict.fromkeys(names, 0)
            for i in range(count):
                part = table.slice(sample_rows + i * rows, rows)
                part = part.take(pa.array(np.arange(rows))).combine_chunks()
                write_parquet(part, at("x.parquet"))
                check("parquet", part, pq.read_table(at("x.parquet")))
                write_vortex("compact")(part, at("x.vortex"))
                check("vortex compact", part, read_vortex(at("x.vortex")))
                write_ndjson(part.to_pylist(), at("x.json"))
                cli("convert", at("x.json"), "-o", at("own.he"), "--schema", at("schema.json"))
                check("helium", part, pyhelium.read_table(at("own.he")))
                cli("convert", at("x.json"), "-o", at("shared.he"), "--schema", at("schema.json"),
                    "--catalog", at("catalog"))
                cli("verify", at("shared.he"), "--catalog", at("catalog"))
                vortex_size = os.path.getsize(at("x.vortex"))
                for name, size in zip(names, [
                    avro_file(part, schema),
                    os.path.getsize(at("x.parquet")),
                    vortex_size,
                    os.path.getsize(at("own.he")),
                    avro_records(part, schema),
                    vortex_size - vortex_schema_bytes(at("x.vortex")),
                    os.path.getsize(at("shared.he")),
                ]):
                    total[name] += size
            print(f"| {rows:,} | " + " | ".join(f"{total[n] / count:,.0f}" for n in names) + " |",
                  flush=True)


def speed(root, rows):
    """Wall and CPU time of writing, best of three. Both formats may use one thread, or
    eight. `helium, schema given` uses encodings chosen beforehand."""
    print("### Writing: seconds of wall time / CPU time\n")
    names = ["vortex default", "vortex compact", "helium default", "helium, schema given",
             "helium optimized"]
    print("| table | MB in memory | threads | " + " | ".join(names) + " |")
    print("|---|---:|---:|" + "---:|" * len(names), flush=True)
    # A new process for each table: memory left over from others changes the times.
    context = multiprocessing.get_context("spawn")
    for name in ["H-Bahn/cell", "Mobile/cell", "Mobile/iperf", "Mobile/latency", REPORTS]:
        process = context.Process(target=speed_of_table, args=(root, rows, name))
        process.start()
        process.join()
        if process.exitcode != 0:
            sys.exit(f"{name}: failed")


REPORTS = "measurement reports"


def speed_of_table(root, rows, name):
    if name == REPORTS:
        table = measurement_reports(root, rows // 2)
    else:
        table = read_csv(os.path.join(root, f"{name}_data.csv"), rows).combine_chunks()
    schema = pyhelium.optimize_schema(without_booleans(table))
    with tempfile.TemporaryDirectory(prefix="vortex_cmp_") as work:
        out = os.path.join(work, "file")
        for threads in [1, 8]:
            # Vortex's workers come on top of the calling thread.
            set_worker_threads(threads - 1)
            writers = [
                write_vortex("default"),
                write_vortex("compact"),
                write_helium(False, threads=threads),
                write_helium(False, threads=threads, schema=schema),
                write_helium(True, threads=threads),
            ]
            cells = []
            for write in writers:
                times = [timed(lambda: write(table, out))[1:] for _ in range(3)]
                cells.append("{:.2f} / {:.2f}".format(*map(min, zip(*times))))
            print(f"| {name} | {table.nbytes / 1e6:.0f} | {threads} | " + " | ".join(cells) + " |",
                  flush=True)


def main():
    parts = {"flat": (flat, 100_000), "nested": (nested, 500_000), "small": (small, None),
             "speed": (speed, 1_000_000)}
    if len(sys.argv) < 3 or sys.argv[1] not in parts:
        sys.exit(__doc__)
    part, rows = parts[sys.argv[1]]
    if rows is None:
        part(sys.argv[2])
    else:
        part(sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else rows)


if __name__ == "__main__":
    main()
