#!/usr/bin/env python3
"""Topic 11: report on the streaming results (edits per article per minute).

Usage:  /var/opt/spark/venv/bin/python scripts/suntingan_report.py [results folder]
        results folder: default data/stream/suntingan_per_menit (written by suntingan_stream.py parquet)
Shows, in UTC:
  1. Edits per minute, newest 20 minutes, by kind     (is the pipeline running, what comes in?)
  2. Most edited articles                             (trending)
  3. Newest 20 article-minutes with every vandalism indicator, flagged when an anonymous
     editor removed more than 1,000 bytes, with a link to the change
Results appear about 2 to 3 minutes after an edit (watermark).
Run it from the repository folder (/var/opt/wiki-pageviews) with Spark's Python.
"""
import os, sys
from pyspark.sql import SparkSession, functions as F

DEFAULT = "data/stream/suntingan_per_menit"
BATAS_HAPUS = -1000  # bytes; a larger deletion than this by an anonymous editor is flagged


def main():
    if len(sys.argv) > 2:
        sys.exit(__doc__)
    path = sys.argv[1] if len(sys.argv) == 2 else DEFAULT
    if not os.path.isdir(path):
        sys.exit(f"{path} not found. Run suntingan_stream.py parquet first.")

    spark = (SparkSession.builder.master("local[1]").appName("suntingan-report")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = (spark.read.parquet(path)
          .withColumn("menit", F.date_format("window.start", "yyyy-MM-dd HH:mm"))
          .withColumn("dugaan_vandalisme",
                      F.when((F.col("suntingan_anonim") > 0) & (F.col("selisih_terkecil") < BATAS_HAPUS),
                             "YA").otherwise("-")))

    total = df.agg(F.sum("jumlah_suntingan").alias("s"), F.min("window.start").alias("a"),
                   F.max("window.end").alias("b"),
                   F.sum((F.col("dugaan_vandalisme") == "YA").cast("int")).alias("v")).first()
    print(f"\nResults: {path}")
    print(f"Edits counted: {total['s'] or 0}, from {total['a']} to {total['b']} (UTC)")
    print(f"Flagged as possible vandalism: {total['v'] or 0}")

    print("\n1. Edits per minute (newest 20 minutes)")
    (df.groupBy("menit").agg(F.sum("jumlah_suntingan").alias("suntingan"),
                             F.sum("suntingan_anonim").alias("anonim"),
                             F.sum("suntingan_bot").alias("bot"),
                             F.sum("suntingan_minor").alias("minor"),
                             F.sum("artikel_baru").alias("baru"))
       .orderBy(F.desc("menit")).show(20, truncate=False))

    print("2. Most edited articles")
    (df.groupBy("judul").agg(F.sum("jumlah_suntingan").alias("suntingan"),
                             F.sum("suntingan_anonim").alias("anonim"),
                             F.sum("artikel_baru").alias("baru"))
       .orderBy(F.desc("suntingan"), "judul").show(10, truncate=False))

    print(f"3. Newest edits with vandalism indicators (flag: anonymous and more than {-BATAS_HAPUS} bytes removed)")
    (df.select("menit", "judul",
               F.col("jumlah_suntingan").alias("suntingan"),
               F.col("suntingan_anonim").alias("anonim"),
               F.col("suntingan_bot").alias("bot"),
               F.col("selisih_terkecil").alias("selisih"),
               "dugaan_vandalisme",
               F.concat(F.lit("https://id.wikipedia.org/w/index.php?diff="),
                        F.col("revisi_terakhir").cast("string")).alias("lihat_perubahan"))
       .orderBy(F.desc("menit"), "judul").show(20, truncate=False))

    spark.stop()


if __name__ == "__main__":
    main()