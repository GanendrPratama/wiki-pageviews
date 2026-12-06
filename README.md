# HBase Wikipedia Pageviews (Kelompok 5, Tugas 9)

Hourly Wikipedia pageviews for `id` / `id.m` (2026-10-25..31 UTC) in HBase 2.6.7,
pseudo-distributed on Hadoop 3.5.0 HDFS with HBase-managed ZooKeeper (originally on a Raspberry Pi).

Table `wiki_pageviews_hourly`, row key `<normalized_title>#<YYYYMMDDHH>`,
column family `pv` (`desktop`, `mobile`, `total`), 5,717,607 rows for the full week.

## Topic 10: processing layer

Hive vs Spark SQL on the same data, with step-by-step instructions, results and screenshots: see [`topic10/`](topic10/README.md).

## Architecture

Hybrid batch + streaming, all on one machine (pseudo-distributed):

| Layer | Batch path (hourly pageviews) | Streaming path (live edits) |
|---|---|---|
| Ingestion | `scripts/fetch_pageviews.sh`, `fetch_latest.sh`: Wikimedia dumps, `id` + `id.m` | `realtime/suntingan_producer.py`: Wikimedia EventStreams (SSE) to Kafka topic `suntingan` (3 partitions, key = article, 7-day retention) |
| Storage | HBase `wiki_pageviews_hourly` on HDFS; Parquet partitioned by `tgl` (`scripts/pageviews_parquet.py`) | HBase `wiki_edits_rt` (every edit, via REST); Parquet `data/stream/suntingan_per_menit` |
| Processing | Spark SQL (Hive 4.2.1 as comparison, `topic10/`); per-article baseline of views | Spark Structured Streaming `realtime/suntingan_stream.py`: 1-minute windows, 2-minute watermark, checkpoints |
| Analysis | Q1-Q3 in `topic10/queries.py` | Stream-static join of edit windows with the pageview baseline: trending articles and possible vandalism (`realtime/aturan.py`) |
| Output | HBase lookups, Spark results | Alerts on the console and `data/stream/peringatan_vandalisme.csv`, `realtime/suntingan_report.py`, live dashboard `dashboard/server.py` (port 8050) |

Rules (in `realtime/aturan.py`):
- **Possible vandalism**: an anonymous editor removes more than 1,000 bytes in one edit. Priority `TINGGI`
  when the article averages 10+ views per hour in the batch layer, otherwise `BIASA`.
- **Trending** in a 1-minute window: 3+ edits on one article, or any edit on an article whose newest hour of
  views is at least 3 times its average and at least 100 views.

## Quick start: everything on one machine

```bash
./jalankan_semua.sh      # install, start, fetch the newest hour of pageviews (~50 MB), then streaming + dashboard
```
Then open http://localhost:8050. Run it again after a restart; finished steps are skipped.

**On a Windows laptop** use WSL (Ubuntu), with at least 6 GB of memory free for it. If WSL is not installed yet, run
`wsl --install -d Ubuntu` in PowerShell as administrator and restart. Then, in the Ubuntu terminal, copy the folder into
Linux (faster than running it from `C:`) and turn Windows line endings back into Linux ones before the first run:
```bash
cp -r /mnt/c/Users/<user>/Documents/Projects/wiki-pageviews ~/ && cd ~/wiki-pageviews
find . -path ./.git -prune -o -type f \( -name '*.sh' -o -name '*.py' -o -name '*.hbase' -o -name '*.xml' -o -name '*.properties' -o -name '*.sql' \) -print0 | xargs -0 sed -i 's/\r$//'
./jalankan_semua.sh
```
The dashboard opens in the Windows browser at http://localhost:8050.

## Real-time layer with Kafka

```bash
./setup.sh && ./start.sh                         # also installs and starts Kafka 4.3.2 (KRaft) and the HBase REST server (port 8070)
scripts/fetch_latest.sh "$PWD" data/tsv <YYYYMMDDHH>   # pageviews from that hour up to the newest dump (one hour is about 52 MB to download)
python3 scripts/pageviews_parquet.py              # Parquet by tgl + baseline (needs pyspark, e.g. topic10/venv/bin/python)
realtime/jalankan.sh                             # keep the real-time layer running (see below)
```

`realtime/jalankan.sh` starts whatever is not running and leaves the rest alone, so it can be run again at any time:
services, Kafka topics, the HBase table, the streaming job (continues from its Spark checkpoint), the producer
(continues right after the last EventStreams event it read, saved in `data/stream/producer_posisi.txt`, so edits made
while it was down are sent too) and the dashboard. Stop it with `realtime/hentikan.sh`.
For a fixed-length run that ends with the report, use `realtime/run_realtime.sh MINUTES` instead.

With pageviews for a single hour the baseline has no earlier hours to compare with, so `rasio_lonjakan` stays empty and
trending comes from edit bursts only; two or more hours enable the jump in views.

The live dashboard is `dashboard/server.py`, started by `realtime/jalankan.sh`: open `http://<machine>:8050` in a browser.
The page asks the server for new data every 5 seconds and redraws itself: possible vandalism with priority and diff
links, the latest edits (about 10 seconds after they happen), edits per minute, trending articles and the batch layer's
jumps in views. To reach it from other computers, run it on a machine they can reach (for example the group's Raspberry Pi
on the same network) and allow port 8050. `python dashboard/build_dashboard.py` writes the same page as one static file
(a snapshot, e.g. for the report); `realtime/run_realtime.sh` rebuilds that file every 10 seconds while it runs.

Or by hand, in separate terminals from `realtime/`: `python suntingan_stream.py run`, `python suntingan_producer.py`,
then `python suntingan_report.py`. Windows close about 2 to 3 minutes after their edits (watermark).

Throughput test: `python suntingan_stream.py bench suntingan-uji` and, next to it,
`python suntingan_uji_producer.py 1500 120` (events per second, seconds; titles from `topic10/data/pageviews.csv`).

## Cloud demo (30 Nov 2026)

A full rerun in the cloud on 30 Nov 2026 (latest 24 hours, HBase, Hive vs Spark SQL, plus a live edit stream
through Spark Structured Streaming into HBase, before Kafka was added: `realtime/collector.py` and `stream_job.py`
are that file-based prototype): see the report in [English](docs/cloud-demo-report.md)
or [Bahasa Indonesia](docs/cloud-demo-report.id.md). Raw results are in
[`results/cloud-2026-11-30/`](results/cloud-2026-11-30/), the dashboard of that run in [`dashboard/wiki-pulse.html`](dashboard/wiki-pulse.html).

## Recreate it

Needs Debian/Ubuntu (x86_64 or aarch64), sudo, ~4 GB RAM, ~3 GB disk.

```bash
git clone git@github.com:GanendrPratama/wiki-pageviews.git
cd wiki-pageviews
./setup.sh      # one time: installs Java 21, Hadoop 3.5.0, HBase 2.6.7 to /opt and formats HDFS
./start.sh      # starts HDFS then HBase (no ssh to localhost needed)
./run_all.sh    # downloads the week from Wikimedia, creates the table, bulk-loads, runs queries
```

For a quick test, load one day only: `./run_all.sh 2026-10-31 2026-10-31`.
The full week downloads 168 hourly dumps (2 at a time, since Wikimedia returns 429 above that).

Then use `hbase shell` (after `source env.sh`), or the web UI at http://localhost:16010.
Stop with `./stop.sh`.

Settings such as install location are in `env.sh`. Override them by exporting first,
for example `INSTALL_DIR=$HOME/apps ./setup.sh`.

## Files

| File | Purpose |
|---|---|
| `jalankan_semua.sh` | Everything in one go: install, start, smallest batch, streaming and dashboard |
| `setup.sh`, `start.sh`, `stop.sh`, `env.sh` | Install, start and stop Hadoop, HBase (+ REST server) and Kafka |
| `run_all.sh` | Full pipeline: fetch, create table, load, query |
| `config/` | Hadoop and HBase config templates (same as the Pi), Kafka KRaft config |
| `scripts/fetch_pageviews.sh` | Download hourly dumps and filter `id`/`id.m` |
| `scripts/prepare_pageviews.py` | Convert a dump to TSV (row key uses file hour minus 1, since file names mark the end of the hour) |
| `scripts/create_table.hbase` | Create the table (GZ, row bloom filter, pre-split) |
| `scripts/load_pageviews.sh` | Bulk load with ImportTsv and completebulkload |
| `scripts/queries.hbase` | Example queries |
| `outputs/` | Logs and query output from the original Pi run |
| `scripts/fetch_latest.sh` | Download every hour from a start hour up to the newest published dump |
| `scripts/pageviews_parquet.py` | Pageview TSV to Parquet partitioned by `tgl`, plus the per-article baseline for the join |
| `realtime/aturan.py` | Shared message schema, paths and the vandalism and trending rules |
| `realtime/create_topics.sh`, `create_table_rt.hbase` | Kafka topics `suntingan`, `suntingan-uji`; HBase table `wiki_edits_rt` |
| `realtime/suntingan_producer.py` | EventStreams `recentchange` to Kafka: id.wikipedia article edits, 8 fields, key = article |
| `realtime/suntingan_stream.py` | Kafka to Spark Structured Streaming: edits to HBase with vandalism flags, 1-minute windows joined with the baseline to Parquet; `bench` mode |
| `realtime/suntingan_report.py` | Edits per minute, trending articles, possible vandalism |
| `realtime/suntingan_uji_producer.py` | Throughput test producer for topic `suntingan-uji` |
| `realtime/run_realtime.sh` | Run the whole real-time layer for N minutes |
| `dashboard/server.py` | Live dashboard Wiki Pantau at port 8050 (the page polls `/api/data` every 5 seconds) |
| `dashboard/build_dashboard.py`, `wiki-pantau.template.html` | Reads the pipeline output for the dashboard; can also write it as one static snapshot file |
| `realtime/collector.py`, `stream_job.py` | Prototype of 30 Nov 2026 without Kafka (files as the landing zone) |
| `topic10/chain_cloud.sh` | Run the whole Hive vs Spark benchmark for one date (`TGL`) |
| `docs/` | Cloud demo report (English and Indonesian) |
| `results/cloud-2026-11-30/` | Logs and results from the cloud run |
| `dashboard/wiki-pulse.html` | Snapshot dashboard of the captured live stream |
