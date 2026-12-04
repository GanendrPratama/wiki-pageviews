# Wiki pageviews: cloud demo results

30 Nov 2026 · Kelompok 5 · [Bahasa Indonesia](cloud-demo-report.id.md)

The full demo ran in the cloud on 30 Nov 2026, on the latest 24 hours of Indonesian Wikipedia pageviews plus a new live edit stream, and it confirms the Pi's conclusion: Spark SQL on date-partitioned Parquet for analysis, HBase for per-article lookups.

- **Batch, HBase.** 719,591 article-hours (29 Nov 06:00 to 30 Nov 06:00 UTC) loaded in 30 s; one article's whole day comes back in 0.03 s.
- **Batch, Hive vs Spark SQL.** Spark was faster on all five benchmark queries, by 2.4x to 7x on 24 hours and 2.2x to 5.8x on the 3x set. Both engines returned the same answers.
- **Real time.** 48,561 live change events in 23 minutes went through Spark Structured Streaming; Indonesian article edits reached HBase in a median 11.1 s.
- **Outputs.** This report, the raw results in [`results/cloud-2026-11-30/`](../results/cloud-2026-11-30/) and the Wiki Pulse dashboard in [`dashboard/wiki-pulse.html`](../dashboard/wiki-pulse.html).

## Setup

The whole stack ran in one cloud container: 4 vCPU (Intel Xeon, 2.3 GHz, x86_64), 15 GB RAM, Ubuntu 24.04, Java 21. Installing Hadoop and HBase with the repo's `setup.sh` took 1 min 27 s.

| Part | Software | Role |
| --- | --- | --- |
| Storage | Hadoop 3.5.0 HDFS, pseudo-distributed | Holds the TSV input and HBase files |
| Serving | HBase 2.6.7 | Per-article hourly lookups (batch) and live edit log (real time) |
| Batch SQL | Hive 4.2.1 on Tez, Docker image `apache/hive:4.2.1` | SQL over CSV, Parquet, partitioned Parquet |
| Batch SQL | Spark SQL, PySpark 4.3.0, `local[*]` | The same three queries, same tables |
| Streaming | Spark Structured Streaming 4.3.0 | Live edit feed into windows, Parquet and HBase |

**Batch data.** The latest 24 hourly pageview dumps from dumps.wikimedia.org, 29 Nov 2026 06:00 to 30 Nov 2026 06:00 UTC (the newest file when the run started was `pageviews-20261130-060000.gz`). Only Indonesian Wikipedia (`id` desktop and `id.m` mobile) articles are kept. Download and filter took 2 min 17 s for 30 hourly files; the 24 used come to 719,591 rows (article × hour), 25 MB of TSV.

**Real-time data.** Wikimedia EventStreams `recentchange`, the live feed of every edit on every Wikimedia wiki. Wikimedia publishes no live pageview stream (pageview dumps arrive hourly, about an hour late), so the real-time layer tracks edits instead.

## Batch layer: HBase

All 719,591 rows were bulk-loaded into `wiki_pageviews_hourly` in 30 s, and a single-article lookup answers in under half a second. The table design is unchanged from the Pi run: row key `<title>#<YYYYMMDDHH>`, column family `pv` with `desktop`, `mobile`, `total`, GZ compression, row bloom filter, pre-split at d, k, p, t.

| Step | Time |
| --- | --- |
| Copy TSV to HDFS + ImportTsv (writes HFiles) | 15.4 s |
| completebulkload (moves HFiles into regions) | 2.7 s |
| Whole load script, incl. HDFS cleanup | 29.7 s |
| `get` one article, one hour (cold) | 0.39 s |
| `scan` one article, 24 hours | 0.03 s |
| `count` all rows | 2.8 s |
| Table size on HDFS | 7.5 MB |

The lookup article is **Nurfaizi Suwandi**, the most-viewed real article in the window (4,043 views on 29 Nov, after the Main Page and three adult-site titles). Its hourly views fell from 455 at 07:00 UTC on 29 Nov to 37 at 20:00 UTC, then picked up again overnight. At 12:00 UTC it had 295 views, 284 of them (96%) on mobile.

Across the whole window, Indonesian Wikipedia got 1,463,470 article views over 215,629 distinct articles; 80.7% were on mobile.

Raw output: [`hbase/hbase_load.log`](../results/cloud-2026-11-30/hbase/hbase_load.log), [`hbase/hbase_queries.out`](../results/cloud-2026-11-30/hbase/hbase_queries.out).

## Processing layer: Hive vs Spark SQL

Spark SQL beat Hive on every query, by 2.2x to 7x, and both engines returned identical answers. The repo's `topic10` benchmark ran unchanged except that the query date became 29 Nov 2026 (the day with 18 of the 24 hours), set through the new `TGL` environment variable in `topic10/queries.py`. Each query runs once to warm up, then three timed runs; the table shows the median. 3x is the repo's synthetic large set: three copies of the 24 hours, each shifted back 7 days (2,158,773 rows, 114 MB CSV).

| Query and table | Hive 1x (s) | Spark 1x (s) | Hive 3x (s) | Spark 3x (s) |
| --- | --- | --- | --- | --- |
| Q1 top 20 articles, CSV | 1.51 | 0.62 | 2.11 | 0.97 |
| Q1 top 20 articles, Parquet | 1.45 | 0.40 | 1.47 | 0.50 |
| Q2 join with hour table, Parquet | 1.26 | 0.43 | 1.65 | 0.38 |
| Q3 one day, partitioned | 0.56 | 0.08 | 0.47 | 0.09 |
| Q3 one day, not partitioned | 0.55 | 0.09 | 0.58 | 0.10 |

Other measurements:

- **Loading.** Hive built its CSV, Parquet and partitioned tables in 14 s (1x) and 18 s (3x). Spark wrote its Parquet copies in 3.5 s and 4.8 s.
- **Memory, peak RSS.** HiveServer2 1,509 MB (always running). Spark 1,869 MB (only while a job runs).
- **Scaling.** Tripling the data barely moved the Parquet queries: Spark Q1 went from 0.40 to 0.50 s, and Q3 stayed under 0.1 s, because a one-day filter skips the other days. Only the CSV scan grew noticeably.

Query answers for 29 Nov 2026 (identical in Hive and Spark):

- **Q1.** Main Page 34,648 views, then an adult-site title (19,889), Bhutan (4,394), Nurfaizi Suwandi (4,043) and RBTV Yogyakarta (3,125).
- **Q2.** Evening (*Malam*, WIB) is busiest with 494k views and 84.0% mobile; daytime (*Siang*) is the most desktop-heavy at 76.6% mobile.
- **Q3.** 517,750 rows and 1,071,087 views on that date.

Raw output: [`results/cloud-2026-11-30/topic10/`](../results/cloud-2026-11-30/topic10/). The whole run is scripted in [`topic10/chain_cloud.sh`](../topic10/chain_cloud.sh).

## Real-time layer: live edit stream

A new streaming path, added for this run, delivered each Indonesian Wikipedia edit to HBase about 11 seconds after it happened. It ran for about 23 minutes on 30 Nov 2026 (10:00 to 10:23 UTC) and handled 48,561 change events from all Wikimedia wikis, about 2,150 a minute. The captured stream is shown in the [Wiki Pulse dashboard](../dashboard/wiki-pulse.html).

How it works:

1. **Collect.** A Python collector ([`realtime/collector.py`](../realtime/collector.py)) holds open Wikimedia's EventStreams `recentchange` feed and writes compact JSON lines to a landing folder, one file every 10 seconds. A watchdog reconnects when the feed goes quiet for 20 s.
2. **Process.** Spark Structured Streaming ([`realtime/stream_job.py`](../realtime/stream_job.py)) picks up new files every 10 seconds. One query counts events, edits, bot events and bytes changed per wiki per 1-minute window (2-minute watermark) and appends them to Parquet.
3. **Serve.** A second query keeps Indonesian Wikipedia article edits and writes them to HBase table `wiki_edits_rt` through the HBase REST server. The row key `<title>#<YYYYMMDDHHMMSS>` mirrors the batch table, so an article's live edit history is one prefix scan.

| Measure | Result |
| --- | --- |
| Micro-batches | 91, every 10 s |
| Edit-to-HBase delay, newest event per batch | median 11.1 s, max 12.2 s |
| Indonesian article edits written to HBase | 49 (`count 'wiki_edits_rt'` = 49) |
| HBase REST write per batch | median 19 ms |
| Busiest source | Wikimedia Commons, 22,370 events (46%) |
| Most-edited Indonesian article | Haji Sumatrabhumi, 7 edits |

The delay is almost all the collector's 10-second file window plus the 10-second trigger; Spark and HBase add well under a second. The first batch after start-up showed 81 to 148 s, because it caught up on files that were already waiting. A first collector version stalled for about a minute when the feed connection hung; the watchdog fixed that, and about one minute of events was lost in the restart.

Per-batch metrics: [`results/cloud-2026-11-30/realtime/metrics.csv`](../results/cloud-2026-11-30/realtime/metrics.csv).

## Comparison with the Raspberry Pi run

The cloud run is not a like-for-like speed test against the Pi: the Pi processed a full week (5,717,607 rows, 25 to 31 Oct 2026), the cloud run 24 hours (719,591 rows, 8 times fewer). Both runs agree on the conclusion: Spark SQL is faster than Hive on every query, and the partitioned Parquet table is the fastest way to answer a one-day question.

| Measure | Raspberry Pi 4, 1 week | Cloud, 24 hours |
| --- | --- | --- |
| Machine | 4 ARM cores, 8 GB RAM | 4 x86 vCPU, 15 GB RAM |
| Rows (1x) | 5,717,607 | 719,591 |
| Hive table build, 1x | about 9 min | 14 s |
| Hive Q1 Parquet / Spark Q1 Parquet | 18.71 s / 4.44 s (4.2x) | 1.45 s / 0.40 s (3.6x) |
| Hive Q2 join / Spark Q2 join | 34.51 s / 5.38 s (6.4x) | 1.26 s / 0.43 s (2.9x) |
| Hive Q3 partitioned / Spark | 4.64 s / 0.44 s (10.5x) | 0.56 s / 0.08 s (7.0x) |
| Peak memory Hive / Spark | 1,697 MB / 3,007 MB | 1,509 MB / 1,869 MB |

The gap between the engines is smaller in the cloud, mostly because Hive's fixed cost per query (starting a Tez job) is a larger share of very short queries.

## Limits

- **Real time means edits, not views.** Wikimedia publishes pageviews only as hourly files, about an hour late. The live layer therefore follows the edit feed; the batch layer can be refreshed every hour by fetching the newest dump.
- **Short window.** 24 hours and a 23-minute stream are small. Hive's fixed Tez start-up dominates at this size, so the engine gap would change on larger data.
- **Dashboard is a snapshot.** The dashboard shows the captured stream, not a live connection to HBase. It can be refreshed by putting new numbers into it.
- **Network.** The real-time collector needs outbound access to `stream.wikimedia.org`.

## How to rerun

On a fresh Linux machine (x86_64 or aarch64) with Docker:

1. `./setup.sh && ./start.sh`, then fetch every hour from a start hour up to the newest dump with `scripts/fetch_latest.sh "$PWD" data/tsv <YYYYMMDDHH>` (it writes one filtered TSV per hour), create the table with `hbase shell -n scripts/create_table.hbase` and run `scripts/load_pageviews.sh data/tsv`.
2. In `topic10`: `./prepare_data.sh`, start the `apache/hive:4.2.1` container, then run `TGL=<date> ./chain_cloud.sh` (or by hand: `TGL=<date> python3 hive_bench.py` and `TGL=<date> ./venv/bin/python spark_bench.py data/pageviews.csv 1x`).
3. Real time: `hbase-daemon.sh start rest -p 8085`, create the table with `create 'wiki_edits_rt', 'e'` in `hbase shell`, then run `python3 realtime/collector.py 25` and `python realtime/stream_job.py 23` side by side (the second with PySpark installed, for example `topic10/venv/bin/python`).
