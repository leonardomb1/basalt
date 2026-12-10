"""Writes the Iceberg test tables Spark 3.5 cannot: a format v3 table with a VARIANT
column, by Spark 4.0 and Iceberg 1.10.1, beside the ones `generate.py` writes.

    docker run --rm -v "$PWD/src/format/testdata/iceberg":/iceberg -v <dir with
      iceberg-spark-runtime-4.0_2.13-1.10.1.jar>:/jars:ro apache/spark:4.0.5-python3 \
      /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy \
      --jars /jars/iceberg-spark-runtime-4.0_2.13-1.10.1.jar /iceberg/generate_spark4.py

expected/<name>.csv holds the rows ordered by `id`, the variant as Spark's to_json.
"""
import csv
import os
import shutil

from pyspark.sql import SparkSession

root = "/iceberg"
spark = (
    SparkSession.builder.appName("basalt-iceberg-fixtures-4")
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

name = "v3_variant"
shutil.rmtree(os.path.join(root, "db", name), ignore_errors=True)
os.makedirs(os.path.join(root, "expected"), exist_ok=True)
sql("CREATE NAMESPACE IF NOT EXISTS fx.db")
sql(f"CREATE TABLE fx.db.{name} (id INT, v VARIANT) USING iceberg TBLPROPERTIES ('format-version'='3')")
sql(f"""INSERT INTO fx.db.{name} VALUES
  (1, parse_json('{{"a": 1, "b": [true, null, "x"], "c": {{"d": 2.5}}}}')),
  (2, parse_json('[1, 2, 3]')),
  (3, parse_json('"text"')),
  (4, parse_json('12345678901234')),
  (5, parse_json('null')),
  (6, NULL)""")
rows = sql(f"SELECT id, to_json(v) AS v FROM fx.db.{name} ORDER BY id").collect()
with open(os.path.join(root, "expected", f"{name}.csv"), "w", newline="") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["id", "v"])
    for r in rows:
        w.writerow([r.id, "" if r.v is None else r.v])
spark.stop()
