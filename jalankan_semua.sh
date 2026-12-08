#!/usr/bin/env bash
# Everything in one go, on a fresh Linux machine or WSL (Ubuntu): install, start the services, fetch the smallest
# batch (the newest hour of pageviews, about 50 MB to download), build the Parquet baseline, then keep the real-time
# layer and the live dashboard running. Safe to run again: steps already done are skipped.
# Usage: ./jalankan_semua.sh        then open http://localhost:8050
set -euo pipefail
REPO=$(cd "$(dirname "$0")" && pwd)
cd "$REPO"
source env.sh

# 1) Install Java, Hadoop, HBase and Kafka once (asks for the sudo password the first time)
[[ -x $KAFKA_HOME/bin/kafka-server-start.sh && -x $HBASE_HOME/bin/hbase ]] || ./setup.sh

# 2) Python environment for Spark, Kafka and the dashboard
PY=$REPO/topic10/venv/bin/python
if [[ ! -x $PY ]]; then
  python3 -m venv topic10/venv 2>/dev/null || { rm -rf topic10/venv; sudo apt-get install -y -qq python3-venv; python3 -m venv topic10/venv; }
fi
"$PY" -c 'import pyspark, confluent_kafka, pyarrow' 2>/dev/null || "$PY" -m pip install -q "pyspark==4.3.0" confluent-kafka pyarrow

# 3) Services
./start.sh

# 4) Smallest batch: the newest hourly pageview dump, into HBase and Parquet
if ! ls data/tsv/*.tsv >/dev/null 2>&1; then
  latest=$(curl -s "https://dumps.wikimedia.org/other/pageviews/$(date -u +%Y)/$(date -u +%Y-%m)/" \
           | grep -o 'pageviews-[0-9]\{8\}-[0-9]\{6\}\.gz' | sort -u | tail -1)
  f=${latest:10:8}${latest:19:2}
  hour=$(date -u -d "${f:0:8} ${f:8:2}:00 UTC - 1 hour" +%Y%m%d%H)   # file names mark the end of the hour
  mkdir -p data/tsv
  source <(sed -n '/^one_hour()/,/^}/p' scripts/fetch_pageviews.sh)
  one_hour "$hour" data/tsv scripts
  out=$(echo "exists 'wiki_pageviews_hourly'" | hbase shell -n 2>/dev/null || true)
  [[ $out == *"does exist"* ]] || hbase shell -n scripts/create_table.hbase < /dev/null > /dev/null 2>&1
  scripts/load_pageviews.sh data/tsv > data/load.log 2>&1
  "$PY" scripts/pageviews_parquet.py data/tsv 2>&1 | grep -E '^(Parquet|Baseline)' || true
fi

# 5) Real-time layer and live dashboard
realtime/jalankan.sh
echo "Open http://localhost:8050 in your browser."
