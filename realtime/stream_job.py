#!/usr/bin/env python3
"""Real-time layer: Spark Structured Streaming over the EventStreams landing zone.
 - Sink 1 (Parquet, append): edits per 1-minute window per wiki, after a 2-minute watermark.
 - Sink 2 (HBase via REST, foreachBatch): every Indonesian Wikipedia article edit, row key
   <normalized_title>#<YYYYMMDDHHMMSS>, so one article's live edit log is a prefix scan, like the batch table.
 - Per micro-batch metrics (rows, end-to-end latency) go to metrics.csv.
Usage: python stream_job.py RUN_MINUTES"""
import base64, csv, json, os, sys, time, urllib.request
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from prepare_pageviews import normalize
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *

HERE = os.path.dirname(os.path.abspath(__file__))
RUN_MIN = float(sys.argv[1]) if len(sys.argv) > 1 else 10
HBASE_REST = "http://localhost:8085/wiki_edits_rt/fakerow"
spark = (SparkSession.builder.master("local[*]").appName("wiki-realtime")
         .config("spark.driver.memory", "2g").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
schema = StructType([StructField(n, t) for n, t in [("ts", LongType()), ("event_time", StringType()),
    ("wiki", StringType()), ("server", StringType()), ("type", StringType()), ("ns", IntegerType()),
    ("title", StringType()), ("user", StringType()), ("bot", BooleanType()), ("delta", LongType())]])
ev = (spark.readStream.schema(schema).option("pathGlobFilter", "*.jsonl").option("maxFilesPerTrigger", 6).json(os.path.join(HERE, "landing"))
      .withColumn("et", F.to_timestamp("event_time")))

# Sink 1: windowed counts per wiki
per_min = (ev.withWatermark("et", "2 minutes")
           .groupBy(F.window("et", "1 minute").alias("w"), "wiki")
           .agg(F.count("*").alias("events"),
                F.sum(F.when(F.col("type") == "edit", 1).otherwise(0)).alias("edits"),
                F.sum(F.when(F.col("bot"), 1).otherwise(0)).alias("bot_events"),
                F.sum(F.abs("delta")).alias("bytes_changed"))
           .select(F.col("w.start").alias("minute"), "wiki", "events", "edits", "bot_events", "bytes_changed"))
q1 = (per_min.writeStream.outputMode("append").format("parquet")
      .option("path", os.path.join(HERE, "out", "per_minute"))
      .option("checkpointLocation", os.path.join(HERE, "chk", "per_minute"))
      .trigger(processingTime="10 seconds").start())

# Sink 2: idwiki article edits into HBase + metrics
b64 = lambda s: base64.b64encode(s.encode()).decode()
metrics_path = os.path.join(HERE, "out", "metrics.csv")
os.makedirs(os.path.dirname(metrics_path), exist_ok=True)
with open(metrics_path, "w") as f:
    f.write("batch,processed_at,rows,idwiki_edits,max_event_time,latency_newest_s,latency_avg_s,hbase_ms\n")

def to_hbase(df, batch_id):
    now = time.time()
    stats = df.agg(F.count("*").alias("n"), F.max("ts").alias("mx"), F.avg("ts").alias("av")).first()
    if not stats["n"]:
        return
    rows = (df.filter((F.col("wiki") == "idwiki") & (F.col("ns") == 0) & (F.col("type").isin("edit", "new")))
              .select("title", "ts", "user", "bot", "delta", "type").collect())
    cells = []
    for r in rows:
        key = f"{normalize(r['title'])}#{time.strftime('%Y%m%d%H%M%S', time.gmtime(r['ts']))}"
        vals = {"e:user": r["user"] or "", "e:bot": str(r["bot"]).lower(), "e:delta": str(r["delta"]),
                "e:type": r["type"], "e:title": r["title"]}
        cells.append({"key": b64(key), "Cell": [{"column": b64(c), "$": b64(v)} for c, v in vals.items()]})
    t0 = time.time()
    if cells:
        req = urllib.request.Request(HBASE_REST, data=json.dumps({"Row": cells}).encode(), method="PUT",
                                     headers={"Content-Type": "application/json", "Accept": "application/json"})
        urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=30).read()
    hbase_ms = (time.time() - t0) * 1000
    with open(metrics_path, "a") as f:
        f.write(f"{batch_id},{time.strftime('%H:%M:%S', time.gmtime(now))},{stats['n']},{len(cells)},"
                f"{time.strftime('%H:%M:%S', time.gmtime(stats['mx']))},{now - stats['mx']:.1f},{now - stats['av']:.1f},{hbase_ms:.0f}\n")
    print(f"batch {batch_id}: {stats['n']} events, {len(cells)} idwiki edits -> HBase, "
          f"newest event {now - stats['mx']:.1f}s old", flush=True)

q2 = (ev.writeStream.foreachBatch(to_hbase)
      .option("checkpointLocation", os.path.join(HERE, "chk", "hbase"))
      .trigger(processingTime="10 seconds").start())
time.sleep(RUN_MIN * 60)
q1.stop(); q2.stop(); spark.stop()
