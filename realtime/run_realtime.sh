#!/usr/bin/env bash
# Real-time layer end to end: Kafka topics and the HBase table, then the producer (EventStreams -> Kafka)
# and the streaming job (Kafka -> Spark -> HBase + Parquet) side by side, with the dashboard rebuilt
# every 10 seconds (open dashboard/wiki-pantau.html in a browser to follow the run), then the report.
# Usage: realtime/run_realtime.sh [MINUTES]   (default 20)
# Before: ./start.sh (HDFS, HBase, HBase REST, Kafka), and for the join with pageviews:
#         scripts/fetch_latest.sh "$PWD" data/tsv <YYYYMMDDHH>  then  scripts/pageviews_parquet.py
set -euo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd)
source "$REPO/env.sh"
MIN=${1:-20}
PY=${PY:-$REPO/topic10/venv/bin/python}
if [[ ! -x $PY ]]; then
  python3 -m venv "$REPO/topic10/venv"
  PY=$REPO/topic10/venv/bin/python
fi
"$PY" -c 'import pyspark, confluent_kafka, pyarrow' 2>/dev/null || "$PY" -m pip install -q "pyspark==4.3.0" confluent-kafka pyarrow

"$REPO/realtime/create_topics.sh"
out=$(echo "exists 'wiki_edits_rt'" | hbase shell -n 2>/dev/null || true)
[[ $out == *"does exist"* ]] || hbase shell -n "$REPO/realtime/create_table_rt.hbase" < /dev/null

LOG=$REPO/data/stream/logs
mkdir -p "$LOG"
cd "$REPO/realtime"
# The stream runs 3 minutes longer than the producer, so the last windows can still close
"$PY" suntingan_stream.py run $((MIN + 3)) > "$LOG/stream.log" 2>&1 &
stream=$!
"$PY" "$REPO/dashboard/build_dashboard.py" --watch 10 > "$LOG/dashboard.log" 2>&1 &
dash=$!
sleep 30   # Spark starts and fetches the Kafka connector on the first run
"$PY" suntingan_producer.py "$MIN" > "$LOG/producer.log" 2>&1
wait $stream
kill $dash
"$PY" "$REPO/dashboard/build_dashboard.py"   # final version, without the reload tag
"$PY" suntingan_report.py | tee "$LOG/report.txt"
echo "Dashboard: $REPO/dashboard/wiki-pantau.html. Logs in $LOG. Live edits in HBase: echo \"scan 'wiki_edits_rt', {LIMIT => 10}\" | hbase shell -n"
