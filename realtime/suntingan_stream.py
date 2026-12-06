#!/usr/bin/env python3
"""Real-time layer: Spark Structured Streaming over the Kafka topic 'suntingan'.

Usage:  python realtime/suntingan_stream.py run [MINUTES]   (default: until Ctrl+C)
        python realtime/suntingan_stream.py console
        python realtime/suntingan_stream.py bench <topic>    (throughput test, e.g. suntingan-uji)

'run' starts two queries, both every 10 seconds, each with its own checkpoint under data/stream/chk/:
  1. Per edit (low latency): join with the pageview baseline, flag possible vandalism
     (anonymous editor removes more than 1,000 bytes; priority TINGGI on popular articles),
     write each edit to HBase 'wiki_edits_rt' through the REST server, print and log alerts.
  2. Per article per 1-minute window (watermark 2 minutes): count edits, join with the baseline
     from the batch layer (stream-static join), flag trending and possible vandalism, append to
     Parquet data/stream/suntingan_per_menit partitioned by tgl. A window is written once it
     closes, about 2 to 3 minutes after its edits.
'console' prints the 1-minute windows (update mode). 'bench' discards the results and every 10 s
prints how many rows per second arrive and how many Spark can process.

The baseline comes from scripts/pageviews_parquet.py; without it the job still runs, with empty
baseline columns. Environment: KAFKA_BOOTSTRAP (localhost:9092), HBASE_REST
(http://localhost:8070, or 'off'), SUMBER_FOLDER (read JSON lines from a folder instead of Kafka,
for offline tests).
"""
import base64, json, os, sys, time, urllib.request
from datetime import datetime
import pyspark
from pyspark.sql import SparkSession, functions as F
from aturan import (BASELINE_PQ, KAFKA, METRICS_CSV, PER_MENIT_PQ, PERINGATAN_CSV, RATA_POPULER, SKEMA_DDL,
                    STREAM, SUNTINGAN_CSV, TOPIC, tandai, vandal_per_suntingan)

HBASE_REST = os.environ.get("HBASE_REST", f"http://localhost:{os.environ.get('HBASE_REST_PORT', '8070')}")
SUMBER_FOLDER = os.environ.get("SUMBER_FOLDER")
TRIGGER = "10 seconds"
BASE_COLS = ["judul", "rata_per_jam", "kunjungan_jam_terakhir", "rasio_lonjakan"]


def session(mode):
    b = (SparkSession.builder.master("local[*]").appName(f"suntingan-{mode}")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.shuffle.partitions", "3")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false"))
    if not SUMBER_FOLDER:  # Kafka connector, matching the installed PySpark (Scala 2.13)
        b = b.config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_events(spark, topic, starting):
    """Kafka value (JSON bytes) -> the 8 columns; 'masuk' = when Kafka received the message."""
    if SUMBER_FOLDER:
        raw = (spark.readStream.text(SUMBER_FOLDER)
               .withColumn("masuk", F.current_timestamp()))
    else:
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
               .option("subscribe", topic).option("startingOffsets", starting).load()
               .select(F.col("value").cast("string").alias("value"), F.col("timestamp").alias("masuk")))
    return (raw.select(F.from_json("value", SKEMA_DDL).alias("e"), "masuk")
               .select("e.*", "masuk")
               .where(F.col("judul").isNotNull())
               .withColumn("waktu", F.to_timestamp("waktu")))


def load_baseline(spark):
    if os.path.isdir(BASELINE_PQ):
        b = spark.read.parquet(BASELINE_PQ).select(*BASE_COLS).cache()
        print(f"Baseline: {b.count():,} articles from {BASELINE_PQ}", flush=True)
        return b
    print(f"No baseline at {BASELINE_PQ} (run scripts/pageviews_parquet.py); baseline columns stay empty",
          flush=True)
    return spark.createDataFrame([], "judul string, rata_per_jam double, kunjungan_jam_terakhir bigint, "
                                     "rasio_lonjakan double")


def per_minute(ev):
    return (ev.withWatermark("waktu", "2 minutes")
              .groupBy(F.window("waktu", "1 minute"), "judul")
              .agg(F.count("*").alias("jumlah_suntingan"),
                   F.sum(F.col("anonim").cast("int")).alias("suntingan_anonim"),
                   F.sum(F.col("bot").cast("int")).alias("suntingan_bot"),
                   F.sum(F.col("minor").cast("int")).alias("suntingan_minor"),
                   F.sum((F.col("jenis") == "new").cast("int")).alias("artikel_baru"),
                   F.min("selisih_ukuran").alias("selisih_terkecil"),
                   F.max("revisi_baru").alias("revisi_terakhir")))


def joined_minutes(ev, baseline):
    # Stream-static join: each closed 1-minute window meets the article's pageview baseline
    return (tandai(F, per_minute(ev).join(baseline, "judul", "left"))
            .select(F.col("window.start").alias("menit"), "judul", "jumlah_suntingan", "suntingan_anonim",
                    "suntingan_bot", "suntingan_minor", "artikel_baru", "selisih_terkecil", "revisi_terakhir",
                    "rata_per_jam", "kunjungan_jam_terakhir", "rasio_lonjakan",
                    "trending", "alasan_trending", "dugaan_vandalisme",
                    F.date_format("window.start", "yyyy-MM-dd").alias("tgl")))


def b64(s):
    return base64.b64encode(s.encode()).decode()


def hbase_put(rows):
    cells = []
    for r in rows:
        key = f"{r['judul']}#{r['waktu'].strftime('%Y%m%d%H%M%S')}"
        vals = {"e:jenis": r["jenis"], "e:bot": str(r["bot"]).lower(), "e:anonim": str(r["anonim"]).lower(),
                "e:selisih": str(r["selisih_ukuran"]), "e:minor": str(r["minor"]).lower(),
                "e:revisi": str(r["revisi_baru"] or ""), "e:vandal": str(r["dugaan_vandalisme"]).lower(),
                "e:prioritas": r["prioritas"] or "",
                "e:rata_kunjungan": "" if r["rata_per_jam"] is None else str(r["rata_per_jam"])}
        cells.append({"key": b64(key), "Cell": [{"column": b64(c), "$": b64(v)} for c, v in vals.items()]})
    req = urllib.request.Request(f"{HBASE_REST}/wiki_edits_rt/fakerow", data=json.dumps({"Row": cells}).encode(),
                                 method="PUT", headers={"Content-Type": "application/json",
                                                        "Accept": "application/json"})
    urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=30).read()


def make_edit_sink(baseline):
    os.makedirs(STREAM, exist_ok=True)
    for path, header in [(METRICS_CSV, "batch,diproses,suntingan,peringatan,suntingan_terbaru,"
                                       "jeda_terbaru_dtk,jeda_rata_dtk,jeda_kafka_dtk,hbase_ms\n"),
                         (PERINGATAN_CSV, "waktu,judul,selisih_ukuran,prioritas,rata_per_jam,lihat_perubahan\n"),
                         (SUNTINGAN_CSV, "waktu,judul,jenis,selisih_ukuran,anonim,bot,vandal,diproses\n")]:
        if not os.path.exists(path):
            with open(path, "w") as f:
                f.write(header)

    def sink(df, batch_id):
        now = time.time()
        vandal = vandal_per_suntingan(F)
        rows = (df.join(baseline, "judul", "left")
                  .withColumn("dugaan_vandalisme", vandal)
                  .withColumn("prioritas", F.when(vandal & (F.coalesce("rata_per_jam", F.lit(0)) >= RATA_POPULER),
                                                  "TINGGI").when(vandal, "BIASA"))
                  .collect())
        if not rows:
            return
        t0 = time.time()
        if HBASE_REST != "off":
            hbase_put(rows)
        hbase_ms = (time.time() - t0) * 1000
        alerts = [r for r in rows if r["dugaan_vandalisme"]]
        done = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(now))
        with open(SUNTINGAN_CSV, "a") as f:  # titles are normalized: no commas or quotes
            for r in sorted(rows, key=lambda r: r["waktu"]):
                f.write(f"{r['waktu']},{r['judul']},{r['jenis']},{r['selisih_ukuran']},{int(r['anonim'])},"
                        f"{int(r['bot'])},{int(bool(r['dugaan_vandalisme']))},{done}\n")
        with open(PERINGATAN_CSV, "a") as f:
            for r in alerts:
                link = f"https://id.wikipedia.org/w/index.php?diff={r['revisi_baru']}"
                print(f"!! DUGAAN VANDALISME [{r['prioritas']}] {r['waktu']} {r['judul']} "
                      f"{r['selisih_ukuran']:+d} byte  {link}", flush=True)
                f.write(f"{r['waktu']},{r['judul']},{r['selisih_ukuran']},{r['prioritas']},"
                        f"{r['rata_per_jam'] if r['rata_per_jam'] is not None else ''},{link}\n")
        ages = [now - r["waktu"].timestamp() for r in rows]
        newest = max(r["waktu"] for r in rows)
        kafka_age = now - max(r["masuk"] for r in rows).timestamp()  # Kafka received -> HBase written
        with open(METRICS_CSV, "a") as f:
            f.write(f"{batch_id},{time.strftime('%H:%M:%S', time.gmtime(now))},{len(rows)},{len(alerts)},"
                    f"{newest.strftime('%H:%M:%S')},{min(ages):.1f},{sum(ages) / len(ages):.1f},{kafka_age:.1f},{hbase_ms:.0f}\n")
        print(f"batch {batch_id}: {len(rows)} edits -> HBase, {len(alerts)} alerts, "
              f"newest edit {min(ages):.1f} s old", flush=True)
    return sink


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def bench(q, topic):
    # Every second, read all new batch reports; every 10 seconds, print what happened in total:
    #   received   = rows that arrived per second (all batches together)
    #   processed  = rows per second while Spark was working (its capacity)
    #   busy       = share of the time Spark was working; near 100% means no spare capacity
    #   max delay  = oldest event's age when its batch finished; small and steady = keeping up,
    #                growing from one line to the next = falling behind (events wait in Kafka)
    print(f"Measuring topic '{topic}'. Start the test producer now. Stop with Ctrl+C.", flush=True)
    print("time      received rows/s  processed rows/s   busy   max delay   batches", flush=True)
    seen, rows, busy, delay, batches = -1, 0, 0.0, 0.0, 0
    start = time.time()
    try:
        while q.isActive:
            time.sleep(1)
            for pr in q.recentProgress:
                if pr["batchId"] <= seen:
                    continue
                seen = pr["batchId"]
                if pr["numInputRows"] == 0:
                    continue
                dur = pr["durationMs"].get("triggerExecution", 0) / 1000
                rows += pr["numInputRows"]
                busy += dur
                batches += 1
                if "min" in pr.get("eventTime", {}):
                    age = (ts(pr["timestamp"]) - ts(pr["eventTime"]["min"])).total_seconds() + dur
                    delay = max(delay, age)
            elapsed = time.time() - start
            if elapsed >= 10:
                if rows:
                    print(f"{time.strftime('%H:%M:%S')}  {rows / elapsed:15.1f}  {rows / busy:16.1f}"
                          f"  {100 * busy / elapsed:5.1f}%  {delay:8.1f} s  {batches:8d}", flush=True)
                rows, busy, delay, batches = 0, 0.0, 0.0, 0
                start = time.time()
    except KeyboardInterrupt:
        q.stop()


def main():
    args = sys.argv[1:]
    mode = args[0] if args else ""
    if not (mode == "run" and len(args) <= 2 or mode == "console" and len(args) == 1
            or mode == "bench" and len(args) == 2):
        sys.exit(__doc__)
    spark = session(mode)

    if mode == "bench":
        # Only events sent during the test; no fixed trigger, so Spark takes the next batch at once
        q = per_minute(read_events(spark, args[1], "latest")).writeStream.outputMode("update").format("noop").start()
        bench(q, args[1])
        return

    baseline = load_baseline(spark)
    ev = read_events(spark, TOPIC, "earliest")  # a restart continues from the checkpoint instead
    if mode == "console":
        q = (joined_minutes(ev, baseline).drop("tgl").writeStream.outputMode("update").format("console")
             .option("truncate", "false").trigger(processingTime=TRIGGER).start())
        q.awaitTermination()
        return

    chk = os.path.join(STREAM, "chk")
    q_edit = (ev.writeStream.foreachBatch(make_edit_sink(baseline))
              .option("checkpointLocation", os.path.join(chk, "suntingan"))
              .trigger(processingTime=TRIGGER).start())
    q_min = (joined_minutes(ev, baseline).writeStream.outputMode("append").format("parquet")
             .partitionBy("tgl").option("path", PER_MENIT_PQ)
             .option("checkpointLocation", os.path.join(chk, "per_menit"))
             .trigger(processingTime=TRIGGER).start())
    print(f"Running: edits -> HBase ({HBASE_REST}), 1-minute windows -> {PER_MENIT_PQ}", flush=True)
    try:
        if len(args) == 2:
            time.sleep(float(args[1]) * 60)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    q_edit.stop()
    q_min.stop()
    spark.stop()


if __name__ == "__main__":
    main()
