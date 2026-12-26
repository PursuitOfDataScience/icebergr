"""Tables as PyIceberg leaves them, for tests/testthat/test-engines.R.

usage: python pyiceberg_tables.py DIR

Every table is written to, changed the way its name says, and written to again, so
that one read crosses the change. DIR/pyiceberg.tsv lists each table's metadata file.
Paths inside Iceberg metadata are absolute, which is why these are made where they are
used and not kept in the repository.
"""

import pathlib
import sys

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import DoubleType, LongType

out = pathlib.Path(sys.argv[1]).resolve() / "pyiceberg"
out.mkdir(parents=True)
catalog = SqlCatalog("py", uri=f"sqlite:///{out}/catalog.db", warehouse=f"file://{out}")
catalog.create_namespace("db")


def table(name, first, change, second, partition=None):
    t = catalog.create_table(f"db.{name}", schema=first.schema)
    if partition:
        with t.update_spec() as u:
            u.add_identity(partition)
    t.append(first)
    changes = change if isinstance(change, list) else [change]
    for one in changes:
        with t.update_schema(allow_incompatible_changes=True) as u:
            one(u)
    if second is not None:
        t.append(second)


int32, int64, f32, f64 = pa.int32(), pa.int64(), pa.float32(), pa.float64()


def struct(**fields):
    return pa.struct([pa.field(k, v) for k, v in fields.items()])


# Widened columns.
ints = pa.table({"id": pa.array([1, 2, 3], int32), "x": pa.array([0.5, 1.5, 2.5], f32)})
longs = pa.table({"id": pa.array([2**33], int64), "x": pa.array([3.5], f64)})


def widen(u):
    u.update_column("id", LongType())
    u.update_column("x", DoubleType())


table("widened", ints, widen, longs)
table("widened_partition", ints, widen, longs, partition="id")


# Renamed, moved and swapped columns.
def rename_and_move(u):
    u.rename_column("paid", "payment")
    u.move_first("refund")


table(
    "renamed",
    pa.table({"paid": pa.array([10.0, 20.0]), "refund": pa.array([1.0, 2.0]), "k": pa.array([1, 2], int32)}),
    rename_and_move,
    pa.table({"refund": pa.array([3.0]), "payment": pa.array([30.0]), "k": pa.array([3], int32)}),
)
table(
    "swapped",
    pa.table({"a": pa.array([1, 2], int32), "b": pa.array([11, 12], int32)}),
    [
        lambda u: u.rename_column("a", "t"),
        lambda u: u.rename_column("b", "a"),
        lambda u: u.rename_column("t", "b"),
    ],
    pa.table({"b": pa.array([3], int32), "a": pa.array([13], int32)}),
)


# Changes inside a struct, a list of structs and a map. `n` is the nested column.
def nested(name, type1, rows1, change, type2, rows2):
    def rows(type_, values, start):
        ids = pa.array(range(start, start + len(values)), int32)
        return pa.table([ids, pa.array(values, type_)], names=["k", "n"])

    table(name, rows(type1, rows1, 1), change, rows(type2, rows2, 1 + len(rows1)))


ab = struct(a=int32, b=pa.string())
two = [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
nested(
    "struct_added", ab, two, lambda u: u.add_column(("n", "c"), DoubleType()),
    struct(a=int32, b=pa.string(), c=f64), [{"a": 3, "b": "z", "c": 0.5}],
)
nested(
    "struct_renamed", ab, two, lambda u: u.rename_column(("n", "b"), "bb"),
    struct(a=int32, bb=pa.string()), [{"a": 3, "bb": "z"}],
)
nested(
    "struct_dropped", ab, two, lambda u: u.delete_column(("n", "a")),
    struct(b=pa.string()), [{"b": "z"}],
)
nested(
    "struct_widened", ab, two, lambda u: u.update_column(("n", "a"), LongType()),
    struct(a=int64, b=pa.string()), [{"a": 2**33, "b": "z"}],
)
numbers = struct(a=int32, b=int32)
nested(
    "struct_moved", numbers, [{"a": 1, "b": 11}, {"a": 2, "b": 12}], lambda u: u.move_first(("n", "b")),
    struct(b=int32, a=int32), [{"b": 13, "a": 3}],
)
nested(
    "list_added", pa.list_(ab), [two, []], lambda u: u.add_column(("n", "element", "c"), DoubleType()),
    pa.list_(struct(a=int32, b=pa.string(), c=f64)), [[{"a": 3, "b": "z", "c": 0.5}]],
)
nested(
    "list_renamed", pa.list_(ab), [two, []], lambda u: u.rename_column(("n", "element", "b"), "bb"),
    pa.list_(struct(a=int32, bb=pa.string())), [[{"a": 3, "bb": "z"}]],
)
nested(
    "map_widened", pa.map_(pa.string(), int32), [[("p", 1)], [("q", 2)]],
    lambda u: u.update_column(("n", "value"), LongType()),
    pa.map_(pa.string(), int64), [[("r", 2**33)]],
)

with open(out.parent / "pyiceberg.tsv", "w") as f:
    for _, name in catalog.list_tables("db"):
        f.write(f"{name}\t{catalog.load_table(('db', name)).metadata_location}\n")
