"""Benchmark: answer the same question (price buckets) three ways and compare run time and storage size.

  A. pandas on the raw CSV       (single machine, no Spark)
  B. Spark on the raw CSV        (<ROOT>/raw, cleaning redone on the fly)
  C. Spark on the silver Parquet (<ROOT>/processed/silver/wines_fr, already clean)

Usage: python src/06_benchmark.py [raw_csv_for_pandas]   (default: data/raw/vivinoallwineexportfrance/...)
Each variant runs once to warm up, then RUNS times; the median time is reported.
"""
import statistics
import sys
import time

import pandas as pd
from pyspark.sql import functions as F
from common import ROOT, spark_session, log

RUNS = 3
CSV = "vivinoallwineexportfrance/vivinoAllWineExportFrance.csv"
local_csv = sys.argv[1] if len(sys.argv) > 1 else f"data/raw/{CSV}"
spark = spark_session("wine-benchmark")

EDGES = [0, 10, 20, 50, 100, 300, float("inf")]
LABELS = ["a. <10", "b. 10-20", "c. 20-50", "d. 50-100", "e. 100-300", "f. 300+"]


def spark_buckets(df):
    bucket = F
    for hi, label in zip(EDGES[1:-1], LABELS):
        bucket = bucket.when(F.col("price_eur") < hi, label)
    bucket = bucket.otherwise(LABELS[-1])
    rows = (df.groupBy(bucket.alias("b")).agg(F.count("*").alias("n"), F.avg("rating").alias("r"))
            .orderBy("b").collect())
    return [(r.b, r.n, round(r.r, 3)) for r in rows]


def a_pandas_csv():
    df = pd.read_csv(local_csv, encoding="utf-8-sig")
    df = df[df["Name_domain"].fillna("").str.strip() != ""]
    df = df[(df["Average_rating"] > 0) & (df["Price"] > 0)].drop_duplicates()
    df["b"] = pd.cut(df["Price"], bins=EDGES, labels=LABELS, right=False)
    g = df.groupby("b", observed=True).agg(n=("Price", "size"), r=("Average_rating", "mean"))
    return [(b, int(row.n), round(float(row.r), 3)) for b, row in g.iterrows()]


def b_spark_csv():
    df = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
          .csv(f"{ROOT}/raw/{CSV}"))
    df = df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])
    df = (df.select(F.trim("Name_domain").alias("winery"), F.trim("Product_name").alias("wine"),
                    F.trim("Region").alias("region"), F.trim("Country").alias("country"),
                    F.col("Average_rating").cast("double").alias("rating"),
                    F.col("Number_of_rates").cast("int").alias("n_ratings"),
                    F.col("Price").cast("double").alias("price_eur"), F.lower(F.trim("Type")).alias("type"))
          .filter("winery != '' and rating > 0 and price_eur > 0").dropDuplicates())
    return spark_buckets(df)


def c_spark_parquet():
    return spark_buckets(spark.read.parquet(f"{ROOT}/processed/silver/wines_fr"))


def size(path):
    """Bytes under a path, local or s3a, through Hadoop (same filesystem Spark reads)."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(conf).getContentSummary(p).getLength()


results, times = {}, {}
for name, fn in [("A. pandas / raw CSV", a_pandas_csv), ("B. Spark / raw CSV", b_spark_csv),
                 ("C. Spark / silver Parquet", c_spark_parquet)]:
    results[name] = fn()  # warm-up (JVM, file cache)
    runs = []
    for _ in range(RUNS):
        t = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t)
    times[name] = statistics.median(runs)
    log(f"{name:<26} median {times[name]:.3f} s  (runs: {', '.join(f'{r:.2f}' for r in runs)})")

ref = results["A. pandas / raw CSV"]
for name, res in results.items():
    assert [(b, n) for b, n, _ in res] == [(b, n) for b, n, _ in ref], f"{name}: different counts"
    assert all(abs(x[2] - y[2]) < 0.001 for x, y in zip(res, ref)), f"{name}: different ratings"
log("same result for A, B and C:", ref)

csv_b, pq_b = size(f"{ROOT}/raw/{CSV}"), size(f"{ROOT}/processed/silver/wines_fr")
log(f"storage  raw CSV {csv_b / 1e6:.2f} MB  vs  silver Parquet {pq_b / 1e6:.2f} MB  "
    f"(Parquet = {pq_b / csv_b:.0%} of the CSV)")
fastest = min(times, key=times.get)
log("fastest:", fastest, "| " + " | ".join(f"{k[:2]} x{v / times[fastest]:.1f}" for k, v in times.items()))
