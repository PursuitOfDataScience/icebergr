"""Read tables that icebergr wrote with DuckDB, PyIceberg and Spark, and compare the
rows with what R says it wrote. For tests/testthat/test-engines-read.R.

usage: python read_back.py WAREHOUSE EXPECTED.json [ICEBERG_SPARK_RUNTIME_JAR]

WAREHOUSE is a directory catalog's. EXPECTED.json maps "db.table" to its "columns"
and "rows", every value written as text and a missing one as null, to the names of the
columns that hold "variants", which are written as JSON, and to the "checksum" that
icebergr_cite() has for it, which is worked out here again. One line is printed for each
table an engine reads differently, and then the exit status is 1.
"""

import base64
import datetime as dt
import decimal
import hashlib
import json
import math
import os
import pathlib
import struct
import sys
import uuid

warehouse = pathlib.Path(sys.argv[1]).resolve()
expected = json.load(open(sys.argv[2], encoding="utf-8"))
jar = sys.argv[3] if len(sys.argv) > 3 else None

# How version 3 follows a row, which an engine tells only if it is asked. PyIceberg cannot.
LINEAGE = ["_row_id", "_last_updated_sequence_number"]


def selected(name):
    """What to ask for, with the numbers of the rows where R says what they are."""
    return ["*"] + [column for column in expected[name]["columns"] if column in LINEAGE]


def text(value):
    """A value as test-engines-read.R writes it."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Inf" if value > 0 else "-Inf"
        return repr(value + 0.0)
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return value.strftime("%Y-%m-%dT%H:%M:%S.%f")
    if isinstance(value, (dt.date, uuid.UUID)):
        return str(value)
    if isinstance(value, dt.time):
        return value.strftime("%H:%M:%S.%f")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, list) and value and all(isinstance(v, tuple) for v in value):
        # A map, as PyArrow has it.
        value = dict(value)
    if isinstance(value, dict):
        if not value:
            return "[]"
        fields = {k: text(v) for k, v in value.items()}
        if all(v is None for v in fields.values()):
            # R has no struct that is missing: all of its fields are.
            return None
        return "{" + ", ".join(f"{k}: {v}" for k, v in fields.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(str(text(v)) for v in value) + "]"
    return str(value)


def plain(value):
    """What a variant holds, in the types that JSON has."""
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, float):
        return decimal.Decimal(repr(value))
    if isinstance(value, dt.datetime):
        return value.isoformat(timespec="microseconds")
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(value).decode()
    return value


def ordered(rows):
    return sorted(rows, key=lambda row: [(v is None, v or "") for v in row])


def newest(name):
    """The table's current metadata file, by the version in its name."""
    files = (warehouse / name.replace(".", "/") / "metadata").glob("v*.metadata.json")
    return str(max(files, key=lambda f: int(f.name[1:].split(".")[0])))


def duckdb_reader():
    import duckdb

    config = {}
    if os.environ.get("DUCKDB_EXTENSION_DIRECTORY"):
        config["extension_directory"] = os.environ["DUCKDB_EXTENSION_DIRECTORY"]
    con = duckdb.connect(config=config)
    con.execute("INSTALL iceberg; LOAD iceberg; SET TimeZone = 'UTC'")

    def read(name):
        path = newest(name)
        codec = ", metadata_compression_codec = 'gzip'" if ".gz." in path else ""
        found = con.execute(f"SELECT {', '.join(selected(name))} FROM iceberg_scan('{path}'{codec})")
        return [c[0] for c in found.description], found.fetchall()

    return read


def checksum(schema, rows):
    """The checksum of rows as ?icebergr_cite describes it, with nothing of icebergr's."""
    from pyiceberg.conversions import to_bytes
    from pyiceberg.types import ListType, MapType, StructType

    def count(n):
        return struct.pack("<i", n)

    def written(kind, value):
        if value is None:
            return count(-1)
        if isinstance(kind, StructType):
            inside = [written(f.field_type, value[f.name]) for f in kind.fields]
            return count(len(inside)) + b"".join(inside)
        if isinstance(kind, ListType):
            return count(len(value)) + b"".join(written(kind.element_type, v) for v in value)
        if isinstance(kind, MapType):
            pairs = [written(kind.key_type, k) + written(kind.value_type, v) for k, v in value]
            return count(len(pairs)) + b"".join(pairs)
        if isinstance(value, float) and math.isnan(value):
            value = math.nan
        value = to_bytes(kind, value)
        return count(len(value)) + value

    kinds = [field.field_type for field in schema.fields]
    total = 0
    for row in rows:
        hashed = hashlib.sha256(b"".join(map(written, kinds, row))).digest()
        total += int.from_bytes(hashed[:16], "big")
    return f"icebergr-1:{total % 2**128:032x}"


def pyiceberg_reader():
    from pyiceberg.table import StaticTable

    def read(name):
        table = StaticTable.from_metadata(newest(name))
        got = table.scan().to_arrow()
        rows = list(zip(*(c.to_pylist() for c in got.columns)))
        want = expected[name].get("checksum")
        if want is not None and want != checksum(table.schema(), rows):
            raise ValueError(f"the checksum is {checksum(table.schema(), rows)}, not {want}")
        return got.column_names, rows

    return read


def spark_reader():
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.jars", jar)
        .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.h.type", "hadoop")
        .config("spark.sql.catalog.h.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    # A timestamp comes back in the process's own time zone, without saying so.
    os.environ["TZ"] = "UTC"
    __import__("time").tzset()

    def read(name):
        # Rows as plain Python values, not Row objects, whatever is nested in them.
        got = spark.table("h." + ".".join(f"`{part}`" for part in name.split("."))).select(*selected(name))
        plain = [tuple(row.asDict(recursive=True).values()) for row in got.collect()]
        return got.columns, plain

    return read


readers = {"DuckDB": duckdb_reader, "PyIceberg": pyiceberg_reader}
if jar:
    readers["Spark"] = spark_reader

wrong = 0
for engine, make in readers.items():
    read = make()
    for name, want in expected.items():
        if engine in want.get("skip", []):
            continue
        try:
            columns, rows = read(name)
            variants = [c in want["variants"] for c in columns]
            rows = ordered([[text(plain(v) if j else v) for v, j in zip(row, variants)] for row in rows])
        except Exception as e:  # noqa: BLE001 - every failure is a finding
            print(f"{engine} cannot read {name}: {type(e).__name__}: {str(e)[:600]}")
            wrong += 1
            continue
        told = [i for i, c in enumerate(want["columns"]) if engine != "PyIceberg" or c not in LINEAGE]
        for row in want["rows"]:
            for i, column in enumerate(want["columns"]):
                if column in want["variants"] and row[i] is not None:
                    row[i] = text(json.loads(row[i], parse_float=decimal.Decimal))
        right = [want["columns"][i] for i in told], ordered([[row[i] for i in told] for row in want["rows"]])
        if (columns, rows) != right:
            # Rows that one of them has and the other has not say more than the first ones.
            other = [row for row in rows if row not in right[1]], [row for row in right[1] if row not in rows]
            print(f"{engine} reads {name} differently.\n  got  {columns} {(other[0] or rows)[:6]}\n"
                  f"  want {right[0]} {(other[1] or right[1])[:6]}")
            wrong += 1
print(f"{len(expected)} tables, {', '.join(readers)}: {wrong} read differently")
sys.exit(1 if wrong else 0)
