"""Parquet files as programs that know nothing of Iceberg write them, for icebergr_add_files().

    python parquet_files.py <directory>

tests/testthat/parquet has the files that this wrote with pyarrow 27 and DuckDB 2.0.1, so that the
package's own tests need no Python. It has not the directories, whose names R would not have in a
package. The engine tests run it again, with the pyarrow and the DuckDB of the day.
"""

import datetime as dt
import decimal
import pathlib
import sys

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

top = pathlib.Path(sys.argv[1])
top.mkdir(parents=True, exist_ok=True)

UTC = dt.timezone.utc
days = [dt.date(2026, 12, 1), dt.date(2026, 12, 2), None]
times = [dt.datetime(2026, 12, 1, 12, 30, 0, 250000), dt.datetime(1969, 12, 31, 23, 59, 59), None]


def write(name, columns, **options):
    path = top / name
    path.parent.mkdir(parents=True, exist_ok=True)
    table = columns if isinstance(columns, pa.Table) else pa.table(columns)
    pq.write_table(table, path, compression="none", **options)


# Every type that a table can have as it is, or that is a narrower one of a type of the table.
write("types.parquet", {
    "flag": pa.array([True, False, None]),
    "tiny": pa.array([-1, 127, None], pa.int8()),
    "small": pa.array([-1, 32767, None], pa.int16()),
    "byte": pa.array([1, 255, None], pa.uint8()),
    "count": pa.array([1, 65535, None], pa.uint16()),
    "n": pa.array([-1, 2**31 - 1, None], pa.int32()),
    "big": pa.array([-1, 2**53 + 1, None], pa.int64()),
    "single": pa.array([-1.5, 0.25, None], pa.float32()),
    "x": pa.array([-1.5, 1e300, None], pa.float64()),
    "price": pa.array([decimal.Decimal("-1.50"), decimal.Decimal("99.99"), None], pa.decimal128(9, 2)),
    "day": pa.array(days, pa.date32()),
    "clock": pa.array([dt.time(1, 2, 3, 4), dt.time(23, 59, 59, 999999), None], pa.time64("us")),
    "local": pa.array(times, pa.timestamp("us")),
    "at": pa.array(times, pa.timestamp("us", "UTC")),
    "name": pa.array(["b", "é", None]),
    "long_name": pa.array(["b", "é", None], pa.large_string()),
    "level": pa.array(["low", "high", None]).dictionary_encode(),
    "raw": pa.array([b"\x00\x01", b"", None], pa.binary()),
    "four": pa.array([b"abcd", b"\xff\xff\xff\xff", None], pa.binary(4)),
    "many": pa.array([[1, 2], [], None], pa.list_(pa.field("item", pa.int32()))),
    "place": pa.array([{"lat": 1.5, "tag": "a"}, {"lat": None, "tag": "b"}, None],
                      pa.struct([("lat", pa.float64()), ("tag", pa.string())])),
    "scores": pa.array([[("a", 1)], [], None], pa.map_(pa.string(), pa.int32())),
}, use_compliant_nested_type=False)

# Two groups of rows, of which only a filter on the values can tell the second.
write("groups.parquet", {
    "id": pa.array(range(1, 7), pa.int32()),
    "name": pa.array(["a", "b", "c", "x" * 100, "y" * 100, "z" * 100]),
    "x": pa.array([1.0, float("nan"), None, 4.0, 5.0, 6.0]),
}, row_group_size=3)

# As Spark writes times unless it is told not to.
write("int96.parquet", {"id": pa.array([1, 2, 3], pa.int32()), "at": pa.array(times, pa.timestamp("us"))},
      use_deprecated_int96_timestamps=True)

# One part of a table, by the values in it or by the directory that a test puts it in.
write("part.parquet", {
    "id": pa.array([1, 2], pa.int32()),
    "amount": pa.array([1.5, None], pa.float64()),
    "kind": ["a", "a"],
    "sold": pa.array([dt.date(2026, 12, 1), dt.date(2026, 12, 31)], pa.date32()),
    "gone": pa.array([None, None], pa.string()),
})
write("ids.parquet", {"id": pa.array([1, 2, 3], pa.int32())})

# As arrow::write_dataset() writes a table that is partitioned by columns, and as DuckDB does.
schema = pa.schema([("region", pa.string()), ("day", pa.date32()), ("id", pa.int32()), ("amount", pa.float64())])
regions = ["north", "north", "a/b=c", "a/b=c", None]
table = pa.table({
    "region": regions,
    "day": [days[0], days[1], days[0], days[0], None],
    "id": [1, 2, 3, 4, 5],
    "amount": [1.5, None, 3.5, 4.5, 5.5],
}, schema)
parquet = ds.ParquetFileFormat()
ds.write_dataset(
    table, top / "hive", format=parquet, existing_data_behavior="overwrite_or_ignore",
    file_options=parquet.make_write_options(compression="none"),
    partitioning=ds.partitioning(pa.schema([schema.field("region"), schema.field("day")]), flavor="hive"),
)

with duckdb.connect() as con:
    con.register("rows", table)
    con.execute(f"copy rows to '{top / 'duckdb'}' (format parquet, partition_by (region, day), overwrite)")

# Values without one type for all of them, and places. DuckDB puts what is in most of the values of
# `v` into columns of their own.
with duckdb.connect() as con:
    con.execute(f"""copy (
        select i::integer as id,
          case i when 1 then {{'a': 1, 'b': 'x', 'c': [1, 2]}}::variant when 2 then {{'a': 'two', 'b': 'y'}}::variant
            when 3 then null else 'text'::variant end as v,
          case when i < 4 then ('POINT(' || i || ' 2)')::geometry end as place
        from range(1, 5) t(i)
      ) to '{top / 'variants.parquet'}' (format parquet, compression uncompressed, geoparquet_version 'none')""")

# What cannot be part of a table as it is, or not of every table.
ids = pa.array([1, 2, 3], pa.int32())
write("milliseconds.parquet", {"id": ids, "at": pa.array(times, pa.timestamp("ms", "UTC"))})
write("nanoseconds.parquet", {"id": ids, "at": pa.array(times, pa.timestamp("ns", "UTC"))})
write("clock.parquet", {"id": ids, "clock": pa.array([1000, 2000, None], pa.time32("ms"))})
write("unsigned.parquet", {"id": pa.array([1, 2, 2**32 - 1], pa.uint32())})
write("empty.parquet", {"id": pa.array([], pa.int32()), "note": pa.array([], pa.string())})
write("more.parquet", {"id": ids, "note": ["a", "b", None], "other": [1.5, 2.5, 3.5]})
write("text.parquet", {"id": ["1", "2", "3"], "note": ["a", "b", None]})
write("silent.parquet", {"id": ids, "note": ["a", "b", None]}, write_statistics=False)
numbered = pa.schema([
    pa.field("note", pa.string(), metadata={"PARQUET:field_id": "1"}),
    pa.field("id", pa.int32(), metadata={"PARQUET:field_id": "2"}),
])
write("numbered.parquet", pa.table({"note": ["a", "b", None], "id": ids}, numbered))
