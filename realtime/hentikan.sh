#!/usr/bin/env bash
# Stop the real-time layer started by jalankan.sh. The producer saves its position on exit, and the
# streaming job's checkpoint keeps its place, so jalankan.sh later continues without a gap.
# Services (HDFS, HBase, Kafka) keep running; stop them with ./stop.sh.
pkill -TERM -f "suntingan_producer.py --posisi"
pkill -f "dashboard/server.py"
sleep 3
pkill -f "suntingan_stream.py run"
echo "Stopped producer, dashboard server and streaming job."
