#!/usr/bin/env python3
"""Batch layer for analytics: hourly pageview TSV -> Parquet partitioned by date (tgl),
then a per-article baseline that the streaming job joins with live edits.

Usage:  python scripts/pageviews_parquet.py [TSV_DIR] [DAYS]
        TSV_DIR default data/tsv (from run_all.sh, fetch_pageviews.sh or fetch_latest.sh)
        DAYS    default 7: how many days before the newest hour the baseline looks back
Writes:
  data/parquet/pageviews           judul, waktu, desktop, mobile, total, partitioned by tgl
  data/parquet/baseline_kunjungan  one row per article:
      kunjungan_total, rata_per_jam (hours before the newest hour, missing hours count as 0),
      puncak_per_jam, kunjungan_jam_terakhir, rasio_lonjakan, persen_mobile, jam_terakhir
"""
import os, sys, time
from datetime import timedelta
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "realtime"))
from aturan import BASELINE_PQ, DATA, MIN_KUNJUNGAN_JAM, PAGEVIEWS_PQ  # noqa: E402

tsv = sys.argv[1] if len(sys.argv) > 1 else os.path.join(DATA, "tsv")
days = int(sys.argv[2]) if len(sys.argv) > 2 else 7

spark = (SparkSession.builder.master("local[*]").appName("pageviews-parquet")
         .config("spark.driver.memory", "3g").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "8").config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1) TSV -> Parquet partitioned by tgl. Row key <judul>#<YYYYMMDDHH> is split back into columns.
t0 = time.perf_counter()
raw = spark.read.csv(tsv, sep="\t", schema="key STRING, desktop LONG, mobile LONG, total LONG")
pv = (raw.select(F.regexp_extract("key", r"^(.*)#(\d{10})$", 1).alias("judul"),
                 F.to_timestamp(F.regexp_extract("key", r"#(\d{10})$", 1), "yyyyMMddHH").alias("waktu"),
                 "desktop", "mobile", "total")
         .where(F.col("judul") != "")
         .withColumn("tgl", F.date_format("waktu", "yyyy-MM-dd")))
pv.write.mode("overwrite").partitionBy("tgl").parquet(PAGEVIEWS_PQ)
pv = spark.read.parquet(PAGEVIEWS_PQ)
n_rows, n_days = pv.count(), pv.select("tgl").distinct().count()
print(f"Parquet: {n_rows:,} rows in {n_days} date partitions -> {PAGEVIEWS_PQ} ({time.perf_counter() - t0:.1f} s)")

# 2) Baseline per article over the last DAYS days up to the newest hour
t0 = time.perf_counter()
last = pv.agg(F.max("waktu")).first()[0]
start = last - timedelta(hours=days * 24 - 1)
win = pv.where((F.col("tgl") >= start.strftime("%Y-%m-%d")) & (F.col("waktu") >= F.lit(start)))
n_hours, first = win.agg(F.countDistinct("waktu"), F.min("waktu")).first()
prior = max(n_hours - 1, 1)
is_last = F.col("waktu") == F.lit(last)
base = (win.groupBy("judul")
           .agg(F.sum("total").alias("kunjungan_total"),
                F.max("total").alias("puncak_per_jam"),
                F.sum(F.when(is_last, F.col("total")).otherwise(0)).alias("kunjungan_jam_terakhir"),
                F.round(100.0 * F.sum("mobile") / F.sum("total"), 1).alias("persen_mobile"))
           .withColumn("rata_per_jam",
                       F.round((F.col("kunjungan_total") - F.col("kunjungan_jam_terakhir")) / F.lit(prior), 2)
                       if n_hours > 1 else F.col("kunjungan_total").cast("double"))
           # A jump needs at least two hours to compare; with one hour the ratio stays empty
           .withColumn("rasio_lonjakan",
                       F.round(F.col("kunjungan_jam_terakhir") / F.greatest(F.col("rata_per_jam"), F.lit(1.0)), 2)
                       if n_hours > 1 else F.lit(None).cast("double"))
           .withColumn("jam_terakhir", F.lit(last)))
base.coalesce(1).write.mode("overwrite").parquet(BASELINE_PQ)
base = spark.read.parquet(BASELINE_PQ)
print(f"Baseline: {base.count():,} articles, {n_hours} hours from {first} to {last} UTC -> {BASELINE_PQ}"
      f" ({time.perf_counter() - t0:.1f} s)")

print("\nArticles whose newest hour jumped most above their average"
      f" (newest hour at least {MIN_KUNJUNGAN_JAM} views):")
(base.where(F.col("kunjungan_jam_terakhir") >= MIN_KUNJUNGAN_JAM)
     .orderBy(F.desc("rasio_lonjakan"))
     .select("judul", "kunjungan_jam_terakhir", "rata_per_jam", "rasio_lonjakan", "persen_mobile")
     .show(10, truncate=40))
spark.stop()
