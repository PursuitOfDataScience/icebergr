"""Tables as Spark and Iceberg's Java library leave them, for tests/testthat/test-engines.R.

usage: python spark_tables.py DIR ICEBERG_SPARK_RUNTIME_JAR

A Hadoop catalog at DIR/spark, which icebergr opens as a "directory" catalog. Every
table is written to, changed the way its name says, and written to again.
"""

import datetime as dt
import os
import pathlib
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

out, jar = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve()
warehouse = out / "spark"
raw = out / "raw"
raw.mkdir(parents=True)

# Spark's workers would otherwise run whichever python3 comes first on the PATH.
os.environ["PYSPARK_PYTHON"] = sys.executable
# PySpark takes a datetime without a zone to be in the process's own.
os.environ["TZ"] = "UTC"
time.tzset()

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.jars", str(jar))
    # On the driver's own class path too, or java() below finds no Iceberg classes.
    .config("spark.driver.extraClassPath", str(jar))
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.h.type", "hadoop")
    .config("spark.sql.catalog.h.warehouse", str(warehouse))
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.warehouse.dir", str(raw / "hive"))
    .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
jvm = spark.sparkContext._jvm


def sql(text):
    return spark.sql(text)


def java(name, namespace="db"):
    """The Iceberg table behind h.<namespace>.<name>, for what Spark has no SQL for."""
    catalog = jvm.org.apache.iceberg.hadoop.HadoopCatalog(
        spark.sparkContext._jsc.hadoopConfiguration(), str(warehouse)
    )
    return catalog.loadTable(jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"{namespace}.{name}"))


sql("CREATE NAMESPACE h.db")

# --- files another tool wrote, registered with add_files --------------------------
# Partition values are only in the directory names, the files carry no field ids, and
# Spark 3 writes a timestamp as INT96 unless told otherwise.
spark.createDataFrame(
    [(1, "x", dt.datetime(2020, 1, 1, 12), "a"), (2, "y", dt.datetime(1969, 7, 20, 20, 17, 40, 5), "a"),
     (3, None, None, "b"), (4, "z", dt.datetime(2026, 1, 1), None)],
    "id INT, v STRING, ts TIMESTAMP, g STRING",
).write.partitionBy("g").parquet(str(raw / "mig"))
sql("CREATE TABLE h.db.mig (id INT, v STRING, ts TIMESTAMP, g STRING) USING iceberg PARTITIONED BY (g)")
sql(f"CALL h.system.add_files(table => 'db.mig', source_table => '`parquet`.`{raw}/mig`')")

spark.createDataFrame(
    [(1, (1, "x"), [1, 2], {"p": 1}), (2, None, None, None)],
    "id INT, st STRUCT<a: INT, b: STRING>, li ARRAY<INT>, mp MAP<STRING, INT>",
).write.parquet(str(raw / "mignest"))
sql(
    "CREATE TABLE h.db.mignest (id INT, st STRUCT<a: INT, b: STRING>, li ARRAY<INT>, mp MAP<STRING, INT>) "
    "USING iceberg"
)
sql(f"CALL h.system.add_files(table => 'db.mignest', source_table => '`parquet`.`{raw}/mignest`')")

# A Parquet file holds a timestamp in the unit its writer chose, whatever the table says.
when = [dt.datetime(2026, 1, 2, 3, 4, 5), dt.datetime(2026, 1, 3)]
for name, unit, zone, kind in [
    ("ts_ms", "ms", None, "TIMESTAMP_NTZ"),
    ("ts_ns", "ns", None, "TIMESTAMP_NTZ"),
    ("tstz_ms", "ms", "UTC", "TIMESTAMP"),
    ("tstz_ns", "ns", "UTC", "TIMESTAMP"),
]:
    (raw / name).mkdir()
    pq.write_table(
        pa.table({"id": pa.array([1, 2], pa.int32()), "ts": pa.array(when, pa.timestamp(unit, tz=zone))}),
        str(raw / name / "part-0.parquet"),
        version="2.6",
        coerce_timestamps=None,
    )
    sql(f"CREATE TABLE h.db.{name} (id INT, ts {kind}) USING iceberg")
    sql("SET spark.sql.legacy.parquet.nanosAsLong = true")
    sql(f"CALL h.system.add_files(table => 'db.{name}', source_table => '`parquet`.`{raw}/{name}`')")
    sql("SET spark.sql.legacy.parquet.nanosAsLong = false")

# --- partitioning that changed ----------------------------------------------------
day = "TIMESTAMP '2026-01-0{} {:02d}:00:00'"
sql("CREATE TABLE h.db.dh (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (days(ts))")
sql(f"INSERT INTO h.db.dh VALUES (1, {day.format(1, 1)}), (2, {day.format(2, 2)})")
sql("ALTER TABLE h.db.dh ADD PARTITION FIELD hours(ts)")
sql(f"INSERT INTO h.db.dh VALUES (3, {day.format(2, 3)})")

sql("CREATE TABLE h.db.bid (id INT, v STRING) USING iceberg")
sql("INSERT INTO h.db.bid VALUES (1, 'a'), (2, 'b')")
sql("ALTER TABLE h.db.bid ADD PARTITION FIELD bucket(4, id) AS id")
sql("INSERT INTO h.db.bid VALUES (3, 'c')")

sql("CREATE TABLE h.db.rebucket (id INT, v STRING) USING iceberg PARTITIONED BY (bucket(4, id))")
sql("INSERT INTO h.db.rebucket VALUES (1, 'a'), (2, 'b')")
sql("ALTER TABLE h.db.rebucket REPLACE PARTITION FIELD id_bucket WITH bucket(8, id)")
sql("INSERT INTO h.db.rebucket VALUES (3, 'c')")

for name, version in [("v1drop", 1), ("v1up", 1), ("v2drop", 2), ("readd", 2)]:
    sql(
        f"CREATE TABLE h.db.{name} (id INT, g STRING) USING iceberg PARTITIONED BY (g) "
        f"TBLPROPERTIES ('format-version' = '{version}')"
    )
    sql(f"INSERT INTO h.db.{name} VALUES (1, 'a'), (2, 'b')")
    sql(f"ALTER TABLE h.db.{name} DROP PARTITION FIELD g")
    sql(f"INSERT INTO h.db.{name} VALUES (3, 'a')")
sql("ALTER TABLE h.db.v1up SET TBLPROPERTIES ('format-version' = '2')")
sql("INSERT INTO h.db.v1up VALUES (4, 'b')")
sql("ALTER TABLE h.db.readd ADD PARTITION FIELD g")
sql("INSERT INTO h.db.readd VALUES (4, 'b')")

sql("CREATE TABLE h.db.dropsrc (id INT, g STRING) USING iceberg PARTITIONED BY (g)")
sql("INSERT INTO h.db.dropsrc VALUES (1, 'a'), (2, 'b')")
sql("ALTER TABLE h.db.dropsrc DROP PARTITION FIELD g")
sql("ALTER TABLE h.db.dropsrc DROP COLUMN g")
sql("INSERT INTO h.db.dropsrc VALUES (3)")

# The same, and then Java writes the manifest of the old files again, with the schema that lacks the
# column and with null for what was made of it.
for version in [1, 2, 3]:
    name = f"h.db.dropsrc_v{version}"
    sql(
        f"CREATE TABLE {name} (id INT, g STRING, d DATE) USING iceberg PARTITIONED BY (g, days(d)) "
        f"TBLPROPERTIES ('format-version' = '{version}')"
    )
    sql(
        f"INSERT INTO {name} VALUES (1, 'a', DATE '2026-01-01'), (2, 'a', DATE '2026-01-01'), "
        "(3, 'b', DATE '2026-01-01'), (4, 'b', NULL), (5, NULL, NULL)"
    )
    sql(f"ALTER TABLE {name} DROP PARTITION FIELD g")
    sql(f"ALTER TABLE {name} DROP PARTITION FIELD days(d)")
    sql(f"ALTER TABLE {name} DROP COLUMNS g, d")
    sql(f"DELETE FROM {name} WHERE id = 1")

# Another column has the name of the one that is gone. The field of that name is still there in
# version 1, as a `void` one.
for version in [1, 2]:
    name = f"h.db.again_v{version}"
    sql(
        f"CREATE TABLE {name} (id INT, g STRING) USING iceberg PARTITIONED BY (g) "
        f"TBLPROPERTIES ('format-version' = '{version}')"
    )
    sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
    sql(f"ALTER TABLE {name} DROP PARTITION FIELD g")
    sql(f"ALTER TABLE {name} DROP COLUMN g")
    sql(f"ALTER TABLE {name} ADD COLUMN g INT")
    sql(f"INSERT INTO {name} VALUES (3, 3)")

# By a field of a struct, which icebergr does not make itself.
sql(
    "CREATE TABLE h.db.inside (id INT, s STRUCT<a: INT, b: STRING>) USING iceberg "
    "PARTITIONED BY (s.a, truncate(1, s.b))"
)
sql(
    "INSERT INTO h.db.inside VALUES (1, named_struct('a', 1, 'b', 'xa')), "
    "(2, named_struct('a', 2, 'b', 'y')), (3, NULL), (4, named_struct('a', NULL, 'b', 'xb'))"
)

# --- names that Avro cannot hold, as partition columns ----------------------------
for name, column in [("dash", "event-type"), ("dot", "event.type"), ("digit", "9col"), ("accent", "été")]:
    sql(f"CREATE TABLE h.db.{name} (id INT, `{column}` STRING) USING iceberg PARTITIONED BY (`{column}`)")
    sql(f"INSERT INTO h.db.{name} VALUES (1, 'a'), (2, 'b'), (3, NULL)")

# --- times before 1970, decimals and text under a transform -----------------------
sql("CREATE TABLE h.db.old_days (id INT, ts TIMESTAMP_NTZ) USING iceberg PARTITIONED BY (days(ts))")
sql(
    "INSERT INTO h.db.old_days VALUES (1, TIMESTAMP_NTZ '1969-12-30 12:00:00.5'), "
    "(2, TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'), (3, TIMESTAMP_NTZ '1970-01-01 00:00:00.5')"
)
sql("CREATE TABLE h.db.old_zone (id INT, ts TIMESTAMP) USING iceberg PARTITIONED BY (ts)")
sql("INSERT INTO h.db.old_zone VALUES (1, TIMESTAMP '1901-01-01 00:00:00'), (2, TIMESTAMP '1970-01-02 00:00:00')")
sql("CREATE TABLE h.db.dec_trunc (id INT, d DECIMAL(9, 2)) USING iceberg PARTITIONED BY (truncate(100, d))")
sql("INSERT INTO h.db.dec_trunc VALUES (1, 1.05), (2, 1.99), (3, 12.34), (4, -3.21)")
sql("CREATE TABLE h.db.city (id INT, city STRING) USING iceberg PARTITIONED BY (truncate(3, city))")
sql("INSERT INTO h.db.city VALUES (1, 'Évry'), (2, 'Évian'), (3, 'Evry'), (4, 'Épinal')")

# --- deletes ----------------------------------------------------------------------
for name, version in [("posdel", 2), ("dv", 3)]:
    sql(
        f"CREATE TABLE h.db.{name} (id INT, v STRING) USING iceberg TBLPROPERTIES "
        f"('format-version' = '{version}', 'write.delete.mode' = 'merge-on-read')"
    )
    sql(f"INSERT INTO h.db.{name} SELECT CAST(id AS INT), CAST(id AS STRING) FROM range(1, 11)")
    sql(f"DELETE FROM h.db.{name} WHERE id % 3 = 0")



def delete_equal(name, v, g=None):
    """Delete the rows with this `v` by an equality delete, which Flink writes and Spark does not.
    That is all of them, or those in the partition `g`."""
    table = java(name)
    schema = table.schema()
    spec, partition = table.specs()[0], None
    if g is not None:
        spec = table.spec()
        row = jvm.org.apache.iceberg.data.GenericRecord.create(schema)
        row.setField("g", g)
        partition = jvm.org.apache.iceberg.PartitionKey(spec, schema)
        partition.partition(row)
    key = schema.select(["v"])
    ids = spark.sparkContext._gateway.new_array(jvm.int, 1)
    ids[0] = schema.findField("v").fieldId()
    file = jvm.org.apache.iceberg.Files.localOutput(f"{warehouse}/db/{name}/data/eq-delete-{v}.parquet")
    builder = getattr(jvm.org.apache.iceberg.data, "GenericFileWriterFactory$Builder")(table)
    factory = builder.equalityFieldIds(ids).equalityDeleteRowSchema(key).build()
    writer = factory.newEqualityDeleteWriter(
        jvm.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(file), spec, partition
    )
    record = jvm.org.apache.iceberg.data.GenericRecord.create(key)
    record.setField("v", v)
    writer.write(record)
    writer.close()
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit()


for name in ["eqdel", "eqdel_dropped"]:
    sql(f"CREATE TABLE h.db.{name} (id INT, v STRING) USING iceberg TBLPROPERTIES ('format-version' = '2')")
    sql(f"INSERT INTO h.db.{name} VALUES (1, 'a'), (2, 'b'), (3, 'a')")
    delete_equal(name, "a")
java("eqdel_dropped").updateSchema().deleteColumn("v").commit()

# Many small files, some from before the table was partitioned, with rows deleted in each way that
# version 2 has: by their place, in a file for a partition or for one data file, and by their
# values, in the whole table or in a partition.
sql(
    "CREATE TABLE h.db.mor (id INT, g STRING, v STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', "
    "'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read')"
)


def thirty(first):
    sql(
        "INSERT INTO h.db.mor SELECT CAST(id AS INT), element_at(array('a', 'b', 'c'), CAST(id % 3 AS INT) + 1), "
        f"CAST(id % 10 AS STRING) FROM range({first}, {first + 30})"
    )


thirty(0)
sql("ALTER TABLE h.db.mor ADD PARTITION FIELD g")
for first in [30, 60, 90]:
    thirty(first)
sql("ALTER TABLE h.db.mor SET TBLPROPERTIES ('write.delete.granularity' = 'partition')")
sql("DELETE FROM h.db.mor WHERE v = '1'")
sql("ALTER TABLE h.db.mor SET TBLPROPERTIES ('write.delete.granularity' = 'file')")
sql("DELETE FROM h.db.mor WHERE v = '3'")
delete_equal("mor", "2")
delete_equal("mor", "4", g="a")
sql("UPDATE h.db.mor SET v = 'new' WHERE v = '5'")
thirty(120)

# A file that the table has twice, once with a row deleted in it. Among other things a table like
# this has every key twice, so it is not one of `db`.
sql("CREATE NAMESPACE h.odd")
sql(
    "CREATE TABLE h.odd.twice (id INT) USING iceberg "
    "TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')"
)
spark.range(1, 5).selectExpr("CAST(id AS INT)").coalesce(1).write.parquet(str(raw / "twice"))
once = (
    f"CALL h.system.add_files(table => 'odd.twice', source_table => '`parquet`.`{raw}/twice`', "
    "check_duplicate_files => false)"
)
sql(once)
sql("DELETE FROM h.odd.twice WHERE id = 1")
sql(once)

# The delete files are from before the column of their partitions was dropped, and the manifest of
# the data files is from after it, when one of them went. So only the former have the partition in
# it. Java itself does not get along with that, so these are not of `db` either.
for version in [2, 3]:
    name = f"h.odd.dropsrc_v{version}"
    sql(
        f"CREATE TABLE {name} (id INT, g STRING) USING iceberg PARTITIONED BY (g) TBLPROPERTIES "
        f"('format-version' = '{version}', 'write.delete.mode' = 'merge-on-read', "
        "'write.delete.granularity' = 'partition')"
    )
    for first in [1, 11]:
        rows = [(first, "'a'"), (first + 1, "'a'"), (first + 2, "'b'"), (first + 3, "'b'"), (first + 4, "NULL")]
        sql(f"INSERT INTO {name} VALUES " + ", ".join(f"({i}, {g})" for i, g in rows))
    sql(f"DELETE FROM {name} WHERE id IN (1, 3, 11)")
    gone = sql(f"SELECT _file FROM {name} WHERE id = 15").first()[0]
    sql(f"ALTER TABLE {name} DROP PARTITION FIELD g")
    sql(f"ALTER TABLE {name} DROP COLUMN g")
    table = java(f"dropsrc_v{version}", "odd")
    change = table.newDelete()
    for manifest in table.currentSnapshot().dataManifests(table.io()):
        files = jvm.org.apache.iceberg.ManifestFiles.read(manifest, table.io(), table.specs()).iterator()
        while files.hasNext():
            file = files.next().copy()
            if file.location() == gone:
                change.deleteFile(file)
    change.commit()

# When Spark compacts a table, the delete files stay, and apply to nothing.
sql(
    "CREATE TABLE h.db.dangling (id INT) USING iceberg "
    "TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')"
)
sql("INSERT INTO h.db.dangling SELECT CAST(id AS INT) FROM range(1, 11)")
sql("DELETE FROM h.db.dangling WHERE id % 3 = 0")
sql("CALL h.system.rewrite_data_files(table => 'db.dangling', options => map('rewrite-all', 'true'))")

# --- version 3 --------------------------------------------------------------------
types = jvm.org.apache.iceberg.types.Types
expressions = jvm.org.apache.iceberg.expressions
for name in ["dflt", "unk", "geom", "geog", "variant"]:
    sql(f"CREATE TABLE h.db.{name} (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3')")
    sql(f"INSERT INTO h.db.{name} VALUES (1), (2), (3)")
java("dflt").updateSchema().addColumn("n", types.IntegerType.get(), expressions.Literal.of(7)).commit()
java("unk").updateSchema().addColumn("u", types.UnknownType.get()).commit()
java("geom").updateSchema().addColumn("g", types.GeometryType.crs84()).commit()
java("geog").updateSchema().addColumn("g", types.GeographyType.crs84()).commit()
java("variant").updateSchema().addColumn("v", types.VariantType.get()).commit()


def append_records(name, rows):
    """Append rows with Java's own writer, for the types that Spark 3.5 has no SQL for."""
    table = java(name)
    file = jvm.org.apache.iceberg.Files.localOutput(f"{warehouse}/db/{name}/data/records.parquet")
    factory = getattr(jvm.org.apache.iceberg.data, "GenericFileWriterFactory$Builder")(table).build()
    writer = factory.newDataWriter(
        jvm.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(file), table.spec(), None
    )
    for row in rows:
        record = jvm.org.apache.iceberg.data.GenericRecord.create(table.schema())
        for field, value in row.items():
            record.setField(field, value)
        writer.write(record)
    writer.close()
    table.newAppend().appendFile(writer.toDataFile()).commit()


# The points (1 2) and (-0.5 90), as well-known binary.
wrap = jvm.java.nio.ByteBuffer.wrap
points = [bytes.fromhex("0101000000" + xy) for xy in ["000000000000f03f0000000000000040", "000000000000e0bf0000000000805640"]]
for name in ["geom", "geog"]:
    append_records(name, [{"id": 4, "g": wrap(points[0])}, {"id": 5, "g": wrap(points[1])}, {"id": 6, "g": None}])

# A variant of each type that JSON has a value for, and of some that it has not.
variants = jvm.org.apache.iceberg.variants
make = variants.Variants
names = jvm.java.util.ArrayList()
for key in ["a", "b", "list"]:
    names.add(key)
metadata = make.metadata(names)
items = make.array()
for item in [make.of("x"), make.of(2), make.ofNull()]:
    items.add(item)
inner, whole = make.object(metadata), make.object(metadata)
inner.put("b", make.of(True))
whole.put("a", inner)
whole.put("b", make.of(7))
whole.put("list", items)
decimal = jvm.java.math.BigDecimal
values = [
    whole, items, make.of("t\u00e9xt \"1\""), make.of(-5), make.of(9007199254740993), make.of(0.5), make.of(False), make.ofNull(),
    make.of(decimal("12345678901234567890.25")), make.ofIsoDate("2026-01-02"),
    make.ofIsoTimestamptz("2026-01-02T03:04:05.250001+00:00"), make.ofIsoTimestampntz("1969-12-31T23:59:59"),
    make.of(wrap(b"\x00\xff\x10")), None,
]
sql("CREATE TABLE h.db.variants (id INT) USING iceberg TBLPROPERTIES ('format-version' = '3')")
java("variants").updateSchema().addColumn("v", types.VariantType.get()).commit()
append_records("variants", [
    {"id": i + 1, "v": value and variants.Variant.of(metadata, value)} for i, value in enumerate(values)
])

# Rows that changed, moved to another file or were deleted, once with the rest of their file
# written again and once with a deletion vector for it. Each keeps its number, and says when it
# changed last. A table that comes from version 2 numbers its rows with its next commit.
def letters(name, first, n):
    sql(
        f"INSERT INTO h.db.{name} SELECT CAST(id AS INT), element_at(array('a', 'b'), CAST(id % 2 AS INT) + 1), "
        f"CAST(id AS STRING) FROM range({first}, {first + n})"
    )


for name, mode in [("moved", "copy-on-write"), ("vectors", "merge-on-read")]:
    sql(
        f"CREATE TABLE h.db.{name} (id INT, g STRING, v STRING) USING iceberg PARTITIONED BY (g) TBLPROPERTIES ("
        f"'format-version' = '3', 'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}')"
    )
    letters(name, 0, 10)
    letters(name, 10, 10)
    sql(f"UPDATE h.db.{name} SET v = 'new' WHERE id % 5 = 0")
    sql(f"DELETE FROM h.db.{name} WHERE id % 4 = 1")
    sql(
        f"MERGE INTO h.db.{name} t USING (SELECT * FROM VALUES (2, 'a', 'm'), (99, 'b', 'n') AS s (id, g, v)) s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"
    )
for name in ["upgraded", "upgraded_on"]:
    sql(
        f"CREATE TABLE h.db.{name} (id INT, g STRING, v STRING) USING iceberg "
        "TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')"
    )
    letters(name, 0, 10)
    sql(f"DELETE FROM h.db.{name} WHERE id % 4 = 1")
    sql(f"ALTER TABLE h.db.{name} SET TBLPROPERTIES ('format-version' = '3')")
letters("upgraded_on", 10, 10)
sql("DELETE FROM h.db.upgraded_on WHERE id % 4 = 2")
# And one that began in version 1, whose snapshots have no sequence number.
sql("CREATE TABLE h.db.upgraded_twice (id INT, g STRING, v STRING) USING iceberg TBLPROPERTIES ('format-version' = '1')")
letters("upgraded_twice", 0, 10)
sql("DELETE FROM h.db.upgraded_twice WHERE id % 4 = 1")
sql("ALTER TABLE h.db.upgraded_twice SET TBLPROPERTIES ('format-version' = '2')")
sql("ALTER TABLE h.db.upgraded_twice SET TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')")
letters("upgraded_twice", 10, 5)
sql("DELETE FROM h.db.upgraded_twice WHERE id % 4 = 2")

# The numbers as Spark reads them.
with open(out / "spark_rows.tsv", "w", encoding="utf-8") as file:
    for name in ["dv", "moved", "vectors", "upgraded", "upgraded_on", "upgraded_twice"]:
        for row in sql(f"SELECT id, _row_id, _last_updated_sequence_number FROM h.db.{name}").collect():
            print(name, *("NA" if v is None else v for v in row), sep="\t", file=file)

# --- other formats and layouts ----------------------------------------------------
for name in ["orc", "avro"]:
    sql(f"CREATE TABLE h.db.{name} (id INT) USING iceberg TBLPROPERTIES ('write.format.default' = '{name}')")
    sql(f"INSERT INTO h.db.{name} VALUES (1), (2)")
sql(
    "CREATE TABLE h.db.objects (id INT, g STRING) USING iceberg PARTITIONED BY (g) "
    "TBLPROPERTIES ('write.object-storage.enabled' = 'true')"
)
sql("INSERT INTO h.db.objects VALUES (1, 'a'), (2, 'b')")
sql(
    "CREATE TABLE h.db.zipped (id INT) USING iceberg "
    "TBLPROPERTIES ('write.metadata.compression-codec' = 'gzip')"
)
sql("INSERT INTO h.db.zipped VALUES (1), (2)")

# --- references and retention, on both older format versions ----------------------
for name, version in [("refs_v1", 1), ("refs_v2", 2)]:
    sql(f"CREATE TABLE h.db.{name} (id INT) USING iceberg TBLPROPERTIES ('format-version' = '{version}')")
    sql(f"INSERT INTO h.db.{name} VALUES (1), (2)")
    sql(f"ALTER TABLE h.db.{name} CREATE TAG `v1.0`")
    sql(f"ALTER TABLE h.db.{name} CREATE BRANCH audit")
    sql(
        f"ALTER TABLE h.db.{name} CREATE OR REPLACE BRANCH main "
        "RETAIN 30 DAYS WITH SNAPSHOT RETENTION 5 SNAPSHOTS 7 DAYS"
    )

print(sorted(row.tableName for row in sql("SHOW TABLES IN h.db").collect()))
spark.stop()
