"""Tests for pyhelium.write_table / pyhelium.read_table — Arrow / pandas interop.

These exercise the Arrow-bridge path that lifts the flat-only limitation of
write_he / read_he: nullable, nested (Struct / List / Map), and semantic
(Date / Datetime / Decimal) columns round-trip through .he files.
"""
import datetime
import decimal
import json
import os

import numpy as np
import pytest

pa = pytest.importorskip("pyarrow")

import pyhelium


# ---------------------------------------------------------------------------
# Basic Arrow Table round-trip
# ---------------------------------------------------------------------------

def test_table_roundtrip_basic(tmp_path):
    tab = pa.table({
        "id": pa.array([1, 2, 3, 4], type=pa.int64()),
        "score": pa.array([1.5, 2.5, 3.5, 4.5], type=pa.float64()),
        "label": pa.array(["a", "b", "c", "d"], type=pa.string()),
    })
    path = str(tmp_path / "basic.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.schema.equals(tab.schema)
    assert out.equals(tab)


def test_table_roundtrip_all_numeric(tmp_path):
    n = 100
    tab = pa.table({
        "i8": pa.array(np.arange(n, dtype=np.int8)),
        "i16": pa.array(np.arange(n, dtype=np.int16)),
        "i32": pa.array(np.arange(n, dtype=np.int32)),
        "i64": pa.array(np.arange(n, dtype=np.int64)),
        "u8": pa.array(np.arange(n, dtype=np.uint8)),
        "u32": pa.array(np.arange(n, dtype=np.uint32)),
        "f32": pa.array(np.random.rand(n).astype(np.float32)),
        "f64": pa.array(np.random.rand(n).astype(np.float64)),
    })
    path = str(tmp_path / "numeric.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


# ---------------------------------------------------------------------------
# Nullable column
# ---------------------------------------------------------------------------

def test_nullable_int_column(tmp_path):
    tab = pa.table({
        "a": pa.array([1, None, 3, None, 5], type=pa.int64()),
    })
    path = str(tmp_path / "nullable.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)
    assert out.column("a").null_count == 2


def test_nullable_string_column(tmp_path):
    tab = pa.table({
        "s": pa.array(["x", None, "z", None], type=pa.string()),
    })
    path = str(tmp_path / "nullstr.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


# ---------------------------------------------------------------------------
# Nested: Struct and List
# ---------------------------------------------------------------------------

def test_struct_column(tmp_path):
    tab = pa.table({
        "person": pa.array(
            [{"name": "ann", "age": 30}, {"name": "bob", "age": 25}, {"name": "cy", "age": 40}],
            type=pa.struct([("name", pa.string()), ("age", pa.int64())]),
        ),
    })
    path = str(tmp_path / "struct.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


def test_list_column(tmp_path):
    tab = pa.table({
        "tags": pa.array([[1, 2, 3], [], [4], [5, 6]], type=pa.list_(pa.int32())),
    })
    path = str(tmp_path / "list.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


def test_list_of_string_column(tmp_path):
    tab = pa.table({
        "words": pa.array([["a", "b"], ["c"], [], ["d", "e", "f"]],
                          type=pa.list_(pa.string())),
    })
    path = str(tmp_path / "lstr.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


def test_map_column(tmp_path):
    tab = pa.table({
        "m": pa.array([[("k1", 1), ("k2", 2)], [("k3", 3)], []],
                      type=pa.map_(pa.string(), pa.int64())),
    })
    path = str(tmp_path / "map.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


@pytest.mark.parametrize("optimize", [True, False])
def test_bool_columns(tmp_path, optimize):
    rows = 5000
    tab = pa.table({
        "random": pa.array(np.random.default_rng(3).random(rows) < 0.1),
        "constant": pa.array([True] * rows),
        "alternating": pa.array([i % 2 == 0 for i in range(rows)]),
        "nullable": pa.array([None if i % 3 == 0 else i % 7 == 0 for i in range(rows)]),
        "nulls": pa.nulls(rows, pa.bool_()),
        "struct": pa.array([{"b": i % 5 == 0} for i in range(rows)]),
    })
    path = str(tmp_path / "bool.he")
    pyhelium.write_table(path, tab, optimize=optimize, stripe_rows=1999)
    assert pyhelium.read_table(path).equals(tab)
    # Arrow stores booleans as bits, which may start in the middle of a byte.
    pyhelium.write_table(path, tab.slice(3, 1001), optimize=optimize)
    assert pyhelium.read_table(path).equals(tab.slice(3, 1001))


def test_pandas_bool_columns(tmp_path):
    pd = pytest.importorskip("pandas")
    df = pd.DataFrame({
        "plain": [True, False, True],
        "nullable": pd.array([True, None, False], dtype="boolean"),
    })
    path = str(tmp_path / "bool.he")
    pyhelium.write_table(path, df)
    back = pyhelium.read_table(path)
    assert back["plain"].to_pylist() == [True, False, True]
    assert back["nullable"].to_pylist() == [True, None, False]


# ---------------------------------------------------------------------------
# Semantic types: Date, Datetime, Decimal
# ---------------------------------------------------------------------------

def test_date32_column(tmp_path):
    tab = pa.table({
        "d": pa.array(
            [datetime.date(2020, 1, 1), datetime.date(2021, 6, 15), datetime.date(1999, 12, 31)],
            type=pa.date32(),
        ),
    })
    path = str(tmp_path / "date.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


def test_timestamp_column(tmp_path):
    tab = pa.table({
        "ts": pa.array(
            [datetime.datetime(2020, 1, 1, 12, 0), datetime.datetime(2020, 1, 2, 13, 30)],
            type=pa.timestamp("us"),
        ),
    })
    path = str(tmp_path / "ts.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


def test_decimal128_column(tmp_path):
    tab = pa.table({
        "amt": pa.array(
            [decimal.Decimal("1.50"), decimal.Decimal("99.99"), decimal.Decimal("0.01")],
            type=pa.decimal128(10, 2),
        ),
    })
    path = str(tmp_path / "dec.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


def test_decimal_nullable_column(tmp_path):
    tab = pa.table({
        "amt": pa.array(
            [decimal.Decimal("1.50"), None, decimal.Decimal("0.01")],
            type=pa.decimal128(10, 2),
        ),
    })
    path = str(tmp_path / "decnull.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.equals(tab)


# ---------------------------------------------------------------------------
# Combined: a realistic mixed table (the headline demonstration)
# ---------------------------------------------------------------------------

def test_mixed_table_roundtrip(tmp_path):
    tab = pa.table({
        "a": pa.array([1, None, 3], type=pa.int64()),
        "d": pa.array([datetime.date(2020, 1, 1), None, datetime.date(2021, 6, 15)],
                      type=pa.date32()),
        "dec": pa.array([decimal.Decimal("1.50"), decimal.Decimal("2.25"), None],
                        type=pa.decimal128(5, 2)),
        "lst": pa.array([[1, 2], [3], []], type=pa.list_(pa.int32())),
        "s": pa.array([{"x": 1, "y": "a"}, {"x": 2, "y": "b"}, {"x": 3, "y": "c"}]),
    })
    path = str(tmp_path / "mixed.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.schema.equals(tab.schema)
    assert out.equals(tab)


# ---------------------------------------------------------------------------
# pandas DataFrame interop (write a DataFrame with a nullable + a date column,
# read it back, assert equality) — the acceptance-bar demonstration.
# ---------------------------------------------------------------------------

def test_pandas_dataframe_roundtrip(tmp_path):
    pd = pytest.importorskip("pandas")
    df = pd.DataFrame({
        "id": pd.array([1, 2, None, 4], dtype="Int64"),       # nullable integer
        "when": pd.to_datetime(["2020-01-01", "2020-01-02",
                                "2020-01-03", "2020-01-04"]),  # datetime
        "name": ["alice", "bob", "carol", "dave"],
    })
    path = str(tmp_path / "frame.he")
    pyhelium.write_table(path, df)

    back = pyhelium.read_table(path).to_pandas()
    # Nullable integer survived (the None is preserved as NA/NaN).
    assert back["id"].isna().tolist() == [False, False, True, False]
    assert back["id"].dropna().tolist() == [1, 2, 4]
    # Datetime values survived.
    assert list(back["when"]) == list(df["when"])
    assert back["name"].tolist() == ["alice", "bob", "carol", "dave"]


def test_pandas_string_column_is_normalized(tmp_path):
    # pandas->pyarrow emits large_string by default; the binding normalizes it
    # to Utf8 so the column writes and round-trips.
    pd = pytest.importorskip("pandas")
    df = pd.DataFrame({"s": ["alpha", "beta", "gamma"]})
    path = str(tmp_path / "strs.he")
    pyhelium.write_table(path, df)
    back = pyhelium.read_table(path)
    assert back.column("s").to_pylist() == ["alpha", "beta", "gamma"]


# ---------------------------------------------------------------------------
# Streaming (multi-stripe) writes + by-stripe / projected reads
# ---------------------------------------------------------------------------

def test_streaming_multistripe(tmp_path):
    n = 1000
    tab = pa.table({
        "x": pa.array(np.arange(n, dtype=np.int64)),
        "y": pa.array((np.arange(n) * 0.5).astype(np.float64)),
    })
    path = str(tmp_path / "stream.he")
    pyhelium.write_table(path, tab, stripe_rows=100)

    out = pyhelium.read_table(path)
    assert out.num_rows == n
    # 1000 rows / 100 per stripe => 10 stripes => 10 chunks.
    assert out.column("x").num_chunks == 10
    assert out.combine_chunks().equals(tab.combine_chunks())


def test_bloom_filters(tmp_path):
    n = 2000
    tab = pa.table({"imsi": pa.array(np.arange(n, dtype=np.int64) * 7919)})
    plain, bloom = str(tmp_path / "plain.he"), str(tmp_path / "bloom.he")
    pyhelium.write_table(plain, tab, stripe_rows=1000)
    pyhelium.write_table(bloom, tab, stripe_rows=1000, bloom_filters=["imsi"])
    # About 1.2 bytes per distinct value.
    assert os.path.getsize(bloom) - os.path.getsize(plain) > n
    assert pyhelium.read_table(bloom).combine_chunks().equals(tab.combine_chunks())
    with pytest.raises(Exception, match="not in schema"):
        pyhelium.write_table(bloom, tab, bloom_filters=["nope"])


def test_optimizer_dictionary_columns(tmp_path):
    """Repeated values make the optimizer store a dictionary; the caller still
    gets back the column type they wrote."""
    n = 5000
    cells = [f"cell-{i % 7}-with-a-long-common-name" for i in range(n)]
    tab = pa.table({
        "cell": pa.array(cells),
        "nullable": pa.array([None if i % 5 == 0 else c for i, c in enumerate(cells)]),
        "nested": pa.array([[{"cell": c}] * (i % 3) for i, c in enumerate(cells)]),
        "wide_int": pa.array([(i * 2654435761 % 11) * 10**15 for i in range(n)]),
        "average": pa.array([-(i * 2654435761 % 97 + 1200) / 13 for i in range(n)]),
        "nested_average": pa.array([[-(i * 2654435761 % 97) / 7] * (i % 3) for i in range(n)]),
    })
    path = str(tmp_path / "dict.he")
    pyhelium.write_table(path, tab, stripe_rows=2000)
    back = pyhelium.read_table(path).combine_chunks()
    assert back.schema.types == tab.schema.types
    assert back.to_pydict() == tab.to_pydict()


def irregular_table(rows, start=0):
    """Numbers without a pattern, a decimal column and one with few values."""
    n = (np.arange(start, start + rows, dtype=np.uint64) * 2654435761) >> np.uint64(7)
    return pa.table({
        "n": pa.array((n % 1000).astype(np.int64)),
        "speed": pa.array((n % 100_000).astype(np.float64) / 1000),
        "cell": pa.array([f"cell-{x}" for x in n % 5], pa.string()),
        "list": pa.array([[int(x)] * int(x % 3) for x in n % 100], pa.list_(pa.int64())),
    })


def test_threads_do_not_change_the_file(tmp_path):
    table = irregular_table(5000)
    files = []
    for threads in [1, 4]:
        path = tmp_path / f"{threads}.he"
        pyhelium.write_table(str(path), table, stripe_rows=1500, threads=threads)
        files.append(path.read_bytes())
    assert files[0] == files[1]


@pytest.mark.parametrize("sample_rows", [0, 1, 100, 4999, 5007, 2**64 - 1])
def test_sample_rows(tmp_path, sample_rows):
    # Batches smaller and larger than the runs of the sample.
    table = pa.concat_tables([irregular_table(n, start=n) for n in [7, 0, 3000, 1, 2000]])
    path = str(tmp_path / "sampled.he")
    pyhelium.write_table(path, table, sample_rows=sample_rows)
    assert pyhelium.read_table(path).to_pydict() == table.to_pydict()


def test_schema_chosen_once_fits_other_tables(tmp_path):
    schema = pyhelium.optimize_schema(irregular_table(5000))
    assert "dictionary" in schema  # "cell"
    others = [
        irregular_table(3000, start=10**6),
        irregular_table(0),
        # Values unlike any in the sample.
        pa.table({
            "n": pa.array([-5, None, 2**62]),
            "speed": pa.array([float("inf"), -0.0, 1 / 3]),
            "cell": pa.array(["", "new", None]),
            "list": pa.array([None, [], [-1, None]]),
        }),
    ]
    for i, table in enumerate(others):
        path = str(tmp_path / f"{i}.he")
        pyhelium.write_table(path, table, schema=schema)
        back = pyhelium.read_table(path)
        assert back.schema.types == table.schema.types
        assert back.to_pydict() == table.to_pydict()


def test_schema_must_match_the_table(tmp_path):
    table = irregular_table(100)
    schema = pyhelium.optimize_schema(table)
    path = str(tmp_path / "x.he")
    for wrong in [table.drop_columns(["n"]), table.append_column("extra", table["n"]),
                  table.set_column(0, "n", table["cell"])]:
        with pytest.raises(ValueError, match="'n'|'extra'"):
            pyhelium.write_table(path, wrong, schema=schema)
    with pytest.raises(ValueError):
        pyhelium.write_table(path, table, schema="{}")


def test_projection(tmp_path):
    tab = pa.table({
        "a": pa.array(np.arange(300, dtype=np.int64)),
        "b": pa.array(np.arange(300, dtype=np.int64) * 2),
        "c": pa.array(["s"] * 300),
    })
    path = str(tmp_path / "proj.he")
    pyhelium.write_table(path, tab, stripe_rows=100)

    only_b = pyhelium.read_table(path, columns=["b"])
    assert only_b.schema.names == ["b"]
    assert only_b.column("b").combine_chunks().equals(tab.column("b").combine_chunks())


def test_stripe_range(tmp_path):
    tab = pa.table({"x": pa.array(np.arange(500, dtype=np.int64))})
    path = str(tmp_path / "ranges.he")
    pyhelium.write_table(path, tab, stripe_rows=100)  # 5 stripes

    middle = pyhelium.read_table(path, stripe_range=(1, 3))
    assert middle.num_rows == 200
    assert middle.column("x").combine_chunks().to_pylist() == list(range(100, 300))


def test_stripe_range_out_of_bounds(tmp_path):
    tab = pa.table({"x": pa.array(np.arange(100, dtype=np.int64))})
    path = str(tmp_path / "oob.he")
    pyhelium.write_table(path, tab, stripe_rows=50)  # 2 stripes
    with pytest.raises(ValueError):
        pyhelium.read_table(path, stripe_range=(0, 99))


# ---------------------------------------------------------------------------
# Encoding control: optimize=True should be no larger than optimize=False
# ---------------------------------------------------------------------------

def test_optimizer_reduces_or_matches_size(tmp_path):
    n = 50_000
    tab = pa.table({
        "seq": pa.array(np.arange(n, dtype=np.int64)),
        "ts": pa.array((1_600_000_000 + np.arange(n) * 60).astype(np.int64)),
    })
    opt = str(tmp_path / "opt.he")
    dfl = str(tmp_path / "default.he")
    pyhelium.write_table(opt, tab, optimize=True)
    pyhelium.write_table(dfl, tab, optimize=False)

    assert os.path.getsize(opt) <= os.path.getsize(dfl)
    # Both must round-trip identically.
    assert pyhelium.read_table(opt).equals(tab)
    assert pyhelium.read_table(dfl).equals(tab)


# ---------------------------------------------------------------------------
# RecordBatch input
# ---------------------------------------------------------------------------

def test_record_batch_input(tmp_path):
    batch = pa.record_batch({"x": pa.array([10, 20, 30], type=pa.int32())})
    path = str(tmp_path / "rb.he")
    pyhelium.write_table(path, batch)
    out = pyhelium.read_table(path)
    assert out.column("x").to_pylist() == [10, 20, 30]


# ---------------------------------------------------------------------------
# Empty table
# ---------------------------------------------------------------------------

def test_empty_table(tmp_path):
    tab = pa.table({"x": pa.array([], type=pa.int64())})
    path = str(tmp_path / "empty.he")
    pyhelium.write_table(path, tab)
    out = pyhelium.read_table(path)
    assert out.num_rows == 0
    assert out.schema.names == ["x"]


# ---------------------------------------------------------------------------
# Error paths
# ---------------------------------------------------------------------------

def test_write_table_bad_input_raises(tmp_path):
    with pytest.raises(TypeError):
        pyhelium.write_table(str(tmp_path / "x.he"), 42)


def test_read_table_missing_column_raises(tmp_path):
    tab = pa.table({"x": pa.array([1, 2, 3], type=pa.int64())})
    path = str(tmp_path / "mc.he")
    pyhelium.write_table(path, tab)
    with pytest.raises(ValueError):
        pyhelium.read_table(path, columns=["nope"])


def test_zstd_level_kwarg(tmp_path):
    # write_table accepts a global zstd_level and round-trips correctly.
    tab = pa.table({
        "id": pa.array(list(range(2000)), type=pa.int64()),
        "s": pa.array([f"row-{i}" for i in range(2000)], type=pa.string()),
    })
    for level in (None, 1, 19):
        path = str(tmp_path / f"lvl_{level}.he")
        pyhelium.write_table(path, tab, zstd_level=level)
        out = pyhelium.read_table(path)
        assert out.equals(tab), f"round-trip mismatch at zstd_level={level}"


@pytest.mark.parametrize("optimize", [True, False])
@pytest.mark.parametrize(
    "item, rows",
    [
        (pa.int64(), [[1, None, 3], None, [], [None]]),
        (pa.string(), [["a", None], None, [""], [None]]),
        (pa.bool_(), [[True, None, False], None, [], [None]]),
        (pa.timestamp("ms"), [[1, None], None]),
        (pa.struct([("a", pa.int64())]), [[{"a": 1}, None], [{"a": None}]]),
        (pa.list_(pa.int64()), [[[1, None], None], [[]], None]),
        (pa.field("item", pa.int64(), nullable=False), [[1, 2], None]),
    ],
)
def test_nulls_inside_lists(tmp_path, item, rows, optimize):
    lists = pa.array(rows, pa.list_(item))
    table = pa.table({"list": lists, "struct": pa.StructArray.from_arrays([lists], ["l"])})
    path = str(tmp_path / "lists.he")
    pyhelium.write_table(path, table, optimize=optimize)
    result = pyhelium.read_table(path)
    assert result.to_pylist() == table.to_pylist()
    assert result.schema == table.schema


def test_slices_of_nested_structs(tmp_path):
    inner = pa.struct([("a", pa.int64()), ("s", pa.string())])
    middle = pa.struct([("inner", inner), ("l", pa.list_(inner))])
    rows = [
        None if i % 7 == 3 else {
            "inner": None if i % 5 == 1 else {"a": i, "s": f"row {i}"},
            "l": [{"a": j, "s": None} for j in range(i % 3)],
        }
        for i in range(40)
    ]
    structs = pa.array(rows, middle)
    offsets = pa.array(range(0, 31, 3), pa.int32())
    table = pa.table({
        "struct": structs,
        "deep": pa.StructArray.from_arrays([structs], ["middle"]),
        "map": pa.array([[("k", row)] for row in rows], pa.map_(pa.string(), middle)),
    })
    lists = pa.table({"l": pa.ListArray.from_arrays(offsets, structs.slice(9, 30))})
    path = str(tmp_path / "slice.he")
    for part in [table, table.slice(0, 5), table.slice(1, 2), table.slice(13, 27),
                 table.slice(39), table.slice(40), lists, lists.slice(4, 3)]:
        for stripe_rows in (None, 4):
            pyhelium.write_table(path, part, stripe_rows=stripe_rows)
            result = pyhelium.read_table(path)
            assert result.to_pylist() == part.to_pylist()
            assert result.schema == part.schema


def test_nested_dictionary_without_values(tmp_path):
    # The rows still have an index, which refers to nothing.
    lists = pa.array([[None], []], pa.list_(pa.dictionary(pa.uint32(), pa.string())))
    path = str(tmp_path / "empty_dictionary.he")
    pyhelium.write_table(path, pa.table({"l": lists}))
    assert pyhelium.read_table(path)["l"].to_pylist() == [[None], []]


@pytest.mark.parametrize(
    "arrow_type, values",
    [
        (pa.float16(), [0.5, None, -2.0]),
        (pa.decimal256(60, 2), [decimal.Decimal("-1.25"), None, decimal.Decimal(10**57)]),
        (pa.time32("s"), [1, None, 86_399]),
        (pa.time64("ns"), [1_000, None, 86_399_999_999_000]),
        (pa.duration("ms"), [-1, None, 2**60]),
    ],
)
def test_types_come_back(tmp_path, arrow_type, values):
    path = str(tmp_path / "t.he")
    table = pa.table({"x": pa.array(values, arrow_type)})
    pyhelium.write_table(path, table)
    assert pyhelium.read_table(path).equals(table)


@pytest.mark.skipif(not hasattr(pa, "uuid"), reason="pyarrow without a UUID type")
def test_uuids_come_back(tmp_path):
    path = str(tmp_path / "t.he")
    storage = pa.array([b"0123456789abcdef", None, bytes(16)], pa.binary(16))
    uuids = pa.ExtensionArray.from_storage(pa.uuid(), storage)
    table = pa.table({"x": uuids, "s": pa.StructArray.from_arrays([uuids], ["id"])})
    pyhelium.write_table(path, table)
    assert pyhelium.read_table(path).equals(table)


def test_categories_and_fixed_size_binary(tmp_path):
    """They come back as strings and binary."""
    path = str(tmp_path / "t.he")
    table = pa.table(
        {
            "category": pa.array(["a", "b", None, "a"]).dictionary_encode(),
            "fixed": pa.array([b"abc", None, b"def", b"ghi"], pa.binary(3)),
        }
    )
    pyhelium.write_table(path, table)
    assert pyhelium.read_table(path).to_pydict() == table.to_pydict()


def test_columns_that_repeat_together_are_in_the_schema(tmp_path):
    """One choice, stored in the schema, serves all tables of the same kind."""

    def table(seed: int) -> pa.Table:
        rng = np.random.default_rng(seed)
        cells = rng.integers(0, 200, 20_000)
        return pa.table(
            {
                "cell": cells * 7919 + seed,
                "operator": [f"op{c % 4}" for c in cells],
                "power": rng.normal(size=20_000),
            }
        )

    schema = pyhelium.optimize_schema(table(1))
    assert json.loads(schema)["column_groups"] == [["cell", "operator"]]
    path = str(tmp_path / "t.he")
    pyhelium.write_table(path, table(2), schema=schema)
    assert pyhelium.read_table(path).equals(table(2))
