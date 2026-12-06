#!/usr/bin/env bash
# Keep the real-time layer running: start whatever is not running, leave the rest alone. Safe to run
# again at any time, e.g. after a restart of the machine:
#   HDFS, HBase (+ REST), Kafka           ./start.sh
#   Kafka topics, HBase 'wiki_edits_rt'   created if missing
#   streaming job                         suntingan_stream.py run, continues from its Spark checkpoint
#   producer                              suntingan_producer.py --posisi, continues right after the last
#                                         EventStreams event it read, so nothing is missed while it was down
#   dashboard                             dashboard/server.py -> http://<this machine>:8050 (live, redraws itself)
# Usage: realtime/jalankan.sh [SINCE]   SINCE (UTC, e.g. 2026-12-06T11:35:00Z) only for the very first start
# Stop everything with realtime/hentikan.sh. Logs: data/stream/logs/
set -euo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd)
source "$REPO/env.sh"
PY=${PY:-$REPO/topic10/venv/bin/python}
if [[ ! -x $PY ]]; then
  python3 -m venv "$REPO/topic10/venv"
  PY=$REPO/topic10/venv/bin/python
fi
"$PY" -c 'import pyspark, confluent_kafka, pyarrow' 2>/dev/null || "$PY" -m pip install -q "pyspark==4.3.0" confluent-kafka pyarrow
STREAM=${STREAM_DIR:-$REPO/data/stream}
LOG=$STREAM/logs
mkdir -p "$LOG"
alive() { pgrep -f "$1" >/dev/null; }
stamp() { date -u '+%Y-%m-%d %H:%M:%S UTC'; }

"$REPO/start.sh" > "$LOG/start.log" 2>&1 || { tail -20 "$LOG/start.log"; exit 1; }
"$REPO/realtime/create_topics.sh" >> "$LOG/start.log" 2>&1
out=$(echo "exists 'wiki_edits_rt'" | hbase shell -n 2>/dev/null || true)
[[ $out == *"does exist"* ]] || hbase shell -n "$REPO/realtime/create_table_rt.hbase" < /dev/null >> "$LOG/start.log" 2>&1

cd "$REPO/realtime"
if ! alive "suntingan_stream.py run"; then
  echo "== start $(stamp)" >> "$LOG/stream.log"
  nohup "$PY" suntingan_stream.py run >> "$LOG/stream.log" 2>&1 &
  echo "streaming job started"
fi
if ! alive "suntingan_producer.py --posisi"; then
  echo "== start $(stamp)" >> "$LOG/producer.log"
  nohup "$PY" suntingan_producer.py --posisi "$STREAM/producer_posisi.txt" ${1:+--since "$1"} \
    >> "$LOG/producer.log" 2>&1 &
  echo "producer started"
fi
if ! alive "dashboard/server.py"; then
  nohup "$PY" "$REPO/dashboard/server.py" >> "$LOG/dashboard.log" 2>&1 &
  echo "dashboard started"
fi
echo "Running. Dashboard: http://localhost:${DASHBOARD_PORT:-8050} (or this machine's address). Logs: $LOG"
