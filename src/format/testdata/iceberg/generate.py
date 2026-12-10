"""Writes the Iceberg test tables in this folder with Spark 3.5 and Iceberg 1.10.1,
the reference implementation, and each one's expected rows as Spark reads them.

    docker run --rm -v "$PWD/src/format/testdata/iceberg":/iceberg -v <dir with
      iceberg-spark-runtime-3.5_2.12-1.10.1.jar>:/jars:ro apache/spark:3.5.10-java17-python3 \
      /opt/spark/bin/spark-submit --jars /jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar \
      /iceberg/generate.py

The tables are written by a Hadoop catalog at /iceberg/db/<name>, so every path in
their metadata starts with file:/iceberg/db/<name>; a reader finds them under
another folder by that recorded location. expected/<name>.csv holds a table's rows
ordered by its first column, NULL as an empty field; expected/<name>@<n>.csv the
rows of its n-th snapshot (from 1) where a test reads one by time travel.
"""
import csv
import os
import shutil

from pyspark.sql import SparkSession

root = "/iceberg"
spark = (
    SparkSession.builder.appName("basalt-iceberg-fixtures")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.fx", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.fx.type", "hadoop")
    .config("spark.sql.catalog.fx.warehouse", f"file:{root}")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.default.parallelism", "1")
    .getOrCreate()
)
sql = spark.sql


def fresh():
    for d in ("db", "expected"):
        shutil.rmtree(os.path.join(root, d), ignore_errors=True)
    os.makedirs(os.path.join(root, "expected"))


def expect(name, query=None, suffix=""):
    df = sql(query or f"SELECT * FROM fx.db.{name}")
    df = df.orderBy(df.columns[0])
    with open(os.path.join(root, "expected", f"{name}{suffix}.csv"), "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(df.columns)
        for r in df.collect():
            w.writerow(["" if v is None else v for v in r])


def snapshots(name):
    return [r.snapshot_id for r in sql(f"SELECT snapshot_id FROM fx.db.{name}.snapshots ORDER BY committed_at").collect()]


def table(name, ddl, props):
    sql(f"CREATE TABLE fx.db.{name} ({ddl}) USING iceberg " + props)


fresh()
sql("CREATE NAMESPACE IF NOT EXISTS fx.db")

# v1: the oldest format, no sequence numbers, a manifest list per snapshot.
table("v1_simple", "id INT, name STRING", "TBLPROPERTIES ('format-version'='1')")
sql("INSERT INTO fx.db.v1_simple VALUES (1, 'alpha'), (2, 'beta'), (3, NULL)")
expect("v1_simple")

# v2, partitioned by day and identity; three snapshots for time travel.
table(
    "v2_parts",
    "id BIGINT, ts TIMESTAMP, cat STRING, amount DECIMAL(10,2)",
    "PARTITIONED BY (days(ts), cat) TBLPROPERTIES ('format-version'='2')",
)
sql("""INSERT INTO fx.db.v2_parts VALUES
  (1, TIMESTAMP '2026-01-01 10:00:00', 'a', 10.50), (2, TIMESTAMP '2026-01-01 11:00:00', 'b', 20.00),
  (3, TIMESTAMP '2026-01-02 09:30:00', 'a', 5.25), (4, TIMESTAMP '2026-01-03 23:59:59', 'c', 0.99)""")
sql("""INSERT INTO fx.db.v2_parts VALUES
  (5, TIMESTAMP '2026-01-02 12:00:00', 'b', 7.00), (6, NULL, NULL, NULL)""")
sql("DELETE FROM fx.db.v2_parts WHERE cat = 'a'")
for i, sid in enumerate(snapshots("v2_parts"), 1):
    expect("v2_parts", f"SELECT * FROM fx.db.v2_parts VERSION AS OF {sid}", f"@{i}")
expect("v2_parts")

# v2 merge-on-read: a DELETE and an UPDATE leave position delete files.
table(
    "v2_posdel",
    "id INT, v STRING",
    "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', "
    "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')",
)
sql("INSERT INTO fx.db.v2_posdel SELECT id, concat('v', id) FROM range(1, 11) AS t(id)")
sql("DELETE FROM fx.db.v2_posdel WHERE id IN (2, 5)")
sql("UPDATE fx.db.v2_posdel SET v = 'seven' WHERE id = 7")
expect("v2_posdel")

# Schema evolution: rename, drop, add, and widen int to bigint, with rows before and after.
table("v2_evolve", "a INT, b STRING, c INT", "TBLPROPERTIES ('format-version'='2')")
sql("INSERT INTO fx.db.v2_evolve VALUES (1, 'one', 100), (2, 'two', 200)")
sql("ALTER TABLE fx.db.v2_evolve RENAME COLUMN b TO bee")
sql("ALTER TABLE fx.db.v2_evolve DROP COLUMN c")
sql("ALTER TABLE fx.db.v2_evolve ADD COLUMN d DOUBLE")
sql("ALTER TABLE fx.db.v2_evolve ALTER COLUMN a TYPE BIGINT")
sql("ALTER TABLE fx.db.v2_evolve ADD COLUMN c INT")
sql("INSERT INTO fx.db.v2_evolve VALUES (3000000000, 'three', 3.5, 7)")
expect("v2_evolve")

# Partition transforms: bucket, truncate, month and hour.
table(
    "v2_transforms",
    "id INT, s STRING, d DATE, ts TIMESTAMP",
    "PARTITIONED BY (bucket(4, id), truncate(2, s), months(d), hours(ts)) TBLPROPERTIES ('format-version'='2')",
)
sql("""INSERT INTO fx.db.v2_transforms VALUES
  (1, 'apple', DATE '2026-01-15', TIMESTAMP '2026-01-15 01:10:00'),
  (2, 'apricot', DATE '2026-02-01', TIMESTAMP '2026-02-01 13:00:00'),
  (3, 'banana', DATE '2026-02-28', TIMESTAMP '2026-02-28 13:45:00'),
  (4, 'cherry', DATE '2025-12-31', TIMESTAMP '2025-12-31 23:00:00')""")
expect("v2_transforms")

# Every primitive Spark writes, and nesting.
table(
    "v2_types",
    "id INT, b BOOLEAN, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(38,9), dt DATE, tsz TIMESTAMP, "
    "ntz TIMESTAMP_NTZ, s STRING, bin BINARY, st STRUCT<x: INT, y: STRING>, arr ARRAY<INT>, m MAP<STRING, INT>",
    "TBLPROPERTIES ('format-version'='2')",
)
sql("""INSERT INTO fx.db.v2_types VALUES
  (1, true, 9000000000, 1.5, 2.25, 12345678901234567890.123456789, DATE '2026-03-01',
   TIMESTAMP '2026-03-01 12:34:56.789', TIMESTAMP_NTZ '2026-03-01 12:34:56.789', 'text', X'CAFE',
   named_struct('x', 1, 'y', 'one'), array(1, 2, 3), map('a', 1, 'b', 2)),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)""")
expect("v2_types")

# v3: a merge-on-read DELETE writes a deletion vector into a Puffin file.
table(
    "v3_dv",
    "id INT, v STRING",
    "TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')",
)
sql("INSERT INTO fx.db.v3_dv SELECT id, concat('v', id) FROM range(1, 21) AS t(id)")
sql("DELETE FROM fx.db.v3_dv WHERE id % 3 = 0")
expect("v3_dv")

# Equality deletes, which Spark does not write: through Iceberg's own writer. A global
# delete by `id` (the table unpartitioned), one by two columns, and an id written
# again after the deletes, which they must not delete (a newer sequence number).
jvm = spark._jvm


def eq_delete(name, cols, rows, partition=None):
    t = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f"fx.db.{name}")
    schema = t.schema()
    ids = spark.sparkContext._gateway.new_array(jvm.int, len(cols))
    for i, c in enumerate(cols):
        ids[i] = schema.findField(c).fieldId()
    del_schema = schema.select(cols)
    factory = jvm.org.apache.iceberg.data.GenericAppenderFactory(schema, t.spec(), ids, del_schema, None)
    out = t.io().newOutputFile(t.locationProvider().newDataLocation(f"eq-{'-'.join(cols)}-{len(rows)}.parquet"))
    enc = jvm.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(out)
    w = factory.newEqDeleteWriter(enc, jvm.org.apache.iceberg.FileFormat.PARQUET, partition)
    for r in rows:
        rec = jvm.org.apache.iceberg.data.GenericRecord.create(del_schema)
        for c, v in zip(cols, r):
            rec.setField(c, v)
        w.write(rec)
    w.close()
    t.newRowDelta().addDeletes(w.toDeleteFile()).commit()


table("v2_eqdel", "id INT, cat STRING, v STRING", "TBLPROPERTIES ('format-version'='2')")
sql("INSERT INTO fx.db.v2_eqdel VALUES (1, 'a', 'x'), (2, 'a', 'y'), (3, 'b', 'x'), (4, 'b', 'y'), (5, 'c', 'z'), (6, NULL, 'x')")
eq_delete("v2_eqdel", ["id"], [[2], [5]])
eq_delete("v2_eqdel", ["cat", "v"], [["b", "y"], [None, "x"]])
sql("INSERT INTO fx.db.v2_eqdel VALUES (2, 'a', 'again')")
expect("v2_eqdel")

# An equality delete scoped to one partition: `id = 1` deletes cat = 'a''s row only.
table("v2_eqpart", "id INT, cat STRING", "PARTITIONED BY (cat) TBLPROPERTIES ('format-version'='2')")
sql("INSERT INTO fx.db.v2_eqpart VALUES (1, 'a'), (1, 'b'), (2, 'a')")
tp = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, "fx.db.v2_eqpart")
key = jvm.org.apache.iceberg.PartitionKey(tp.spec(), tp.schema())
key.set(0, "a")
eq_delete("v2_eqpart", ["id"], [[1]], key)
expect("v2_eqpart")

# A table migrated from plain Parquet (Hive-style folders) by add_files: its files
# carry no field ids, so it reads them by the name mapping add_files gives it, and
# no `cat` column, whose value is its partition's in the manifest.
table("v2_migrated", "id INT, v STRING, cat STRING", "PARTITIONED BY (cat) TBLPROPERTIES ('format-version'='2')")
hive = os.path.join(root, "db", "v2_migrated", "hive")
spark.createDataFrame([(1, "x", "a"), (2, "y", "a"), (3, "z", "b")], "id INT, v STRING, cat STRING") \
    .write.partitionBy("cat").parquet(f"file:{hive}")
sql(f"CALL fx.system.add_files(table => 'db.v2_migrated', source_table => '`parquet`.`file:{hive}`')")
expect("v2_migrated")

spark.stop()
