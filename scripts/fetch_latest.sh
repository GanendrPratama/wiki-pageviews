#!/usr/bin/env bash
# Fetch every hour from START_TS (YYYYMMDDHH) up to the newest dump published, as one filtered TSV per hour.
# Usage: scripts/fetch_latest.sh REPO_DIR OUT_DIR START_TS   e.g. scripts/fetch_latest.sh "$PWD" data/tsv 2026112906
set -euo pipefail
REPO=$1; OUT=$2; START=$3
LATEST=$(curl -s "https://dumps.wikimedia.org/other/pageviews/$(date -u +%Y)/$(date -u +%Y-%m)/" | grep -o 'pageviews-[0-9]\{8\}-[0-9]\{6\}\.gz' | sort -u | tail -1)
f=${LATEST:10:8}${LATEST:19:2}
END=$(date -u -d "${f:0:8} ${f:8:2}:00 UTC - 1 hour" +%Y%m%d%H)
echo "window $START .. $END (newest file $LATEST)"
mkdir -p "$OUT"
source <(sed -n '/^one_hour()/,/^}/p' "$REPO/scripts/fetch_pageviews.sh")
export -f one_hour
ts=$START
while [[ $ts -le $END ]]; do echo $ts; ts=$(date -u -d "${ts:0:8} ${ts:8:2}:00 UTC + 1 hour" +%Y%m%d%H); done \
 | xargs -P 2 -I{} bash -c 'one_hour "$@"' _ {} "$OUT" "$REPO/scripts"
