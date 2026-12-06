#!/usr/bin/env python3
"""Report on the streaming results: edits per article per minute, joined with the pageview baseline.

Usage:  python realtime/suntingan_report.py [MINUTES]
        MINUTES: how far back from the newest window the trending list looks (default 60)
Shows, in UTC:
  1. Edits per minute, newest 20 minutes, by kind        (is the pipeline running, what comes in?)
  2. Trending articles: an edit burst (3+ edits in a minute), or edits on an article whose
     newest hour of views is at least 3x its average (from the batch layer)
  3. Possible vandalism: an anonymous editor removed more than 1,000 bytes, with how often the
     article is read and a link to the change
Results appear about 2 to 3 minutes after an edit (watermark). Reads data/stream/suntingan_per_menit.
"""
import os, sys
from pyspark.sql import SparkSession, functions as F
from aturan import (BATAS_HAPUS, MIN_KUNJUNGAN_JAM, MIN_RASIO_LONJAKAN, MIN_SUNTINGAN_BURST, PER_MENIT_PQ,
                    RATA_POPULER)


def main():
    if len(sys.argv) > 2:
        sys.exit(__doc__)
    minutes = int(sys.argv[1]) if len(sys.argv) == 2 else 60
    if not os.path.isdir(PER_MENIT_PQ):
        sys.exit(f"{PER_MENIT_PQ} not found. Run realtime/suntingan_stream.py run first.")

    spark = (SparkSession.builder.master("local[1]").appName("suntingan-report")
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.parquet(PER_MENIT_PQ).withColumn("menit_txt", F.date_format("menit", "yyyy-MM-dd HH:mm"))

    t = df.agg(F.sum("jumlah_suntingan").alias("s"), F.countDistinct("judul").alias("j"),
               F.min("menit").alias("a"), F.max("menit").alias("b"),
               F.sum(F.col("trending").cast("int")).alias("tr"),
               F.sum(F.col("dugaan_vandalisme").cast("int")).alias("v"),
               F.sum(F.col("rata_per_jam").isNotNull().cast("int")).alias("cocok"),
               F.count("*").alias("n")).first()
    print(f"\nResults: {PER_MENIT_PQ}")
    print(f"Edits: {t['s'] or 0} on {t['j']} articles, windows from {t['a']} to {t['b']} UTC")
    print(f"Article-minutes matched with the pageview baseline: {t['cocok']} of {t['n']}")
    print(f"Trending article-minutes: {t['tr'] or 0}, possible vandalism: {t['v'] or 0}")

    print("\n1. Edits per minute (newest 20 minutes)")
    (df.groupBy("menit_txt").agg(F.sum("jumlah_suntingan").alias("suntingan"),
                                 F.countDistinct("judul").alias("artikel"),
                                 F.sum("suntingan_anonim").alias("anonim"),
                                 F.sum("suntingan_bot").alias("bot"),
                                 F.sum("artikel_baru").alias("baru"),
                                 F.sum(F.col("dugaan_vandalisme").cast("int")).alias("vandal"))
       .orderBy(F.desc("menit_txt")).withColumnRenamed("menit_txt", "menit").show(20, truncate=False))

    recent = df.where(F.col("menit") >= F.lit(t["b"]) - F.expr(f"INTERVAL {minutes} MINUTES"))
    print(f"2. Trending articles, last {minutes} minutes (rule: {MIN_SUNTINGAN_BURST}+ edits in one minute, or "
          f"newest hour >= {MIN_RASIO_LONJAKAN:g}x average and >= {MIN_KUNJUNGAN_JAM} views)")
    (recent.groupBy("judul")
           .agg(F.sum("jumlah_suntingan").alias("suntingan"),
                F.max("jumlah_suntingan").alias("maks_per_menit"),
                F.max("kunjungan_jam_terakhir").alias("kunjungan_jam_terakhir"),
                F.max("rata_per_jam").alias("rata_per_jam"),
                F.max("rasio_lonjakan").alias("rasio"),
                F.max(F.col("trending").cast("int")).alias("tr"),
                F.first("alasan_trending", ignorenulls=True).alias("alasan"))
           .where(F.col("tr") == 1).drop("tr")
           .orderBy(F.desc("suntingan"), F.desc("rasio")).show(10, truncate=40))

    print(f"   Most edited articles, last {minutes} minutes (with their views from the batch layer)")
    (recent.groupBy("judul")
           .agg(F.sum("jumlah_suntingan").alias("suntingan"), F.sum("suntingan_anonim").alias("anonim"),
                F.max("kunjungan_jam_terakhir").alias("kunjungan_jam_terakhir"),
                F.max("rata_per_jam").alias("rata_per_jam"))
           .orderBy(F.desc("suntingan"), "judul").show(10, truncate=40))

    print(f"3. Possible vandalism (anonymous editor, more than {-BATAS_HAPUS} bytes removed; "
          f"priority TINGGI when read {RATA_POPULER}+ times per hour)")
    (df.where("dugaan_vandalisme")
       .select(F.col("menit_txt").alias("menit"), "judul", F.col("selisih_terkecil").alias("selisih"),
               F.col("suntingan_anonim").alias("anonim"), "rata_per_jam",
               F.when(F.coalesce("rata_per_jam", F.lit(0)) >= RATA_POPULER, "TINGGI").otherwise("BIASA")
                .alias("prioritas"),
               F.concat(F.lit("https://id.wikipedia.org/w/index.php?diff="),
                        F.col("revisi_terakhir").cast("string")).alias("lihat_perubahan"))
       .orderBy(F.desc("menit"), "judul").show(20, truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
